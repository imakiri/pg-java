package one.imakiri.pg.booking;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * All booking SQL. Every mutation is a single statement so it commits atomically without an
 * explicit transaction; concurrency correctness rests on the resources_locks exclusion
 * constraint (+ the per-resource FOR UPDATE serialize trigger), not on isolation levels.
 */
@Repository
class BookingRepository {

    private final JdbcTemplate jdbc;

    BookingRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    /** Create one resource (the API's inventory) and return its resource_id as the inventoryId. */
    UUID createInventory() {
        UUID inventoryId = UUID.randomUUID();
        jdbc.update("INSERT INTO pgjava.resources(resource_id) VALUES (?)", inventoryId.toString());
        return inventoryId;
    }

    boolean inventoryExists(UUID inventoryId) {
        Boolean exists = jdbc.queryForObject(
                "SELECT EXISTS(SELECT 1 FROM pgjava.resources WHERE resource_id = ?)",
                Boolean.class, inventoryId.toString());
        return Boolean.TRUE.equals(exists);
    }

    // TODO ? use only resources_locks for availability check
    /** 1 if the resource is free (no active hold, no live non-cancelled booking), else 0. */
    int availability(UUID inventoryId) {
        Integer n = jdbc.queryForObject("""
                SELECT count(*) FROM pgjava.resources r
                WHERE r.resource_id = ?
                  AND NOT EXISTS (SELECT 1 FROM pgjava.resources_locks l
                                  WHERE l.resource_idx = r.resource_idx AND l.lock_period @> now())
                  AND NOT EXISTS (SELECT 1 FROM pgjava.resources_booked b
                                  WHERE b.resource_idx = r.resource_idx
                                    AND NOT EXISTS (SELECT 1 FROM pgjava.bookings_canceled c
                                                    WHERE c.booking_id = b.booking_id))
                """, Integer.class, inventoryId.toString());
        return n == null ? 0 : n;
    }

    /** Insert or ignore a user by external id, return its internal user_idx. */
    long ensureUser(UUID userId) {
        jdbc.update("INSERT INTO pgjava.users(user_id) VALUES (?) ON CONFLICT (user_id) DO NOTHING",
                userId.toString());
        return jdbc.queryForObject("SELECT user_idx FROM pgjava.users WHERE user_id = ?",
                Long.class, userId.toString());
    }

    // TODO ? use only resources_locks for availability check
    /**
     * Atomically hold the resource for 10 minutes. Empty = resource not free (held or booked).
     * May throw an exclusion violation if a concurrent hold won the race; the caller retries and
     * then finds it occupied (-> empty -> 409).
     */
    Optional<Dtos.BookingResponse> hold(UUID bookingId, UUID inventoryId, long userIdx) {
        var rows = jdbc.query("""
                INSERT INTO pgjava.resources_locks(booking_id, user_idx, resource_idx, lock_period)
                SELECT ?::uuid, ?, r.resource_idx, tstzrange(now(), now() + interval '10 minutes', '[)')
                FROM pgjava.resources r
                WHERE r.resource_id = ?
                  AND NOT EXISTS (SELECT 1 FROM pgjava.resources_locks l
                                  WHERE l.resource_idx = r.resource_idx AND l.lock_period @> now())
                  AND NOT EXISTS (SELECT 1 FROM pgjava.resources_booked b
                                  WHERE b.resource_idx = r.resource_idx
                                    AND NOT EXISTS (SELECT 1 FROM pgjava.bookings_canceled c
                                                    WHERE c.booking_id = b.booking_id))
                LIMIT 1
                RETURNING booking_id, upper(lock_period)
                """,
                (rs, i) -> new Dtos.BookingResponse(
                        rs.getObject("booking_id", UUID.class), "HELD",
                        rs.getObject("upper", OffsetDateTime.class)),
                bookingId, userIdx, inventoryId.toString());
        return rows.stream().findFirst();
    }

    /** HELD -> BOOKED. Empty if the hold is missing, expired, or already confirmed. */
    boolean confirm(UUID bookingId) {
        return jdbc.update("""
                INSERT INTO pgjava.resources_booked(user_idx, resource_idx, booking_id)
                SELECT l.user_idx, l.resource_idx, l.booking_id
                FROM pgjava.resources_locks l
                WHERE l.booking_id = ?::uuid
                  AND l.lock_period @> now()
                  AND NOT EXISTS (SELECT 1 FROM pgjava.resources_booked b WHERE b.booking_id = l.booking_id)
                """, bookingId) == 1;
    }

    /**
     * BOOKED -> CANCELLED, atomically in one statement. The CTE records the cancel; the UPDATE
     * (driven off the CTE) ends the hold window now, releasing the time-based exclusion lock so the
     * resource frees and can be booked again. CANCELLED is terminal for the booking, not the
     * resource. Returns false if not booked / already cancelled. Concurrent double-cancel loses
     * the bookings_canceled PK race -> DataIntegrityViolationException.
     */
    boolean cancel(UUID bookingId) {
        return jdbc.update("""
                WITH c AS (
                    INSERT INTO pgjava.bookings_canceled(booking_id)
                    SELECT b.booking_id FROM pgjava.resources_booked b
                    WHERE b.booking_id = ?::uuid
                      AND NOT EXISTS (SELECT 1 FROM pgjava.bookings_canceled x WHERE x.booking_id = b.booking_id)
                    RETURNING booking_id
                )
                UPDATE pgjava.resources_locks l
                SET lock_period = tstzrange(lower(l.lock_period), now(), '[)')
                FROM c WHERE l.booking_id = c.booking_id
                """, bookingId) == 1;
    }

    Optional<Dtos.BookingResponse> find(UUID bookingId) {
        return jdbc.query(STATUS_SELECT + " WHERE l.booking_id = ?::uuid", STATUS_MAPPER, bookingId)
                .stream().findFirst();
    }

    List<Dtos.BookingResponse> userBookings(UUID userId) {
        return jdbc.query(STATUS_SELECT +
                " JOIN pgjava.users u ON u.user_idx = l.user_idx WHERE u.user_id = ?" +
                " ORDER BY upper(l.lock_period) DESC", STATUS_MAPPER, userId.toString());
    }

    // Every booking begins life as a hold row, so resources_locks is the spine of the status view.
    private static final String STATUS_SELECT = """
            SELECT l.booking_id,
                   CASE WHEN c.booking_id IS NOT NULL THEN 'CANCELLED'
                        WHEN b.booking_id IS NOT NULL THEN 'BOOKED'
                        WHEN l.lock_period @> now() THEN 'HELD'
                        ELSE 'EXPIRED' END AS status,
                   upper(l.lock_period) AS expires_at
            FROM pgjava.resources_locks l
            LEFT JOIN pgjava.resources_booked b ON b.booking_id = l.booking_id
            LEFT JOIN pgjava.bookings_canceled c ON c.booking_id = l.booking_id
            """;

    private static final org.springframework.jdbc.core.RowMapper<Dtos.BookingResponse> STATUS_MAPPER =
            (rs, i) -> new Dtos.BookingResponse(
                    rs.getObject("booking_id", UUID.class),
                    rs.getString("status"),
                    rs.getObject("expires_at", OffsetDateTime.class));
}
