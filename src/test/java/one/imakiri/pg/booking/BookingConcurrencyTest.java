package one.imakiri.pg.booking;

import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.web.server.ResponseStatusException;

import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Integration test for the booking flow against a real Postgres (no Spring context, plain
 * JdbcTemplate wiring). Exercises the spec's mandatory scenarios: concurrent hold, lifecycle,
 * expiry, cancel-frees-seat. The double-booking guarantee comes from the resources_locks
 * exclusion constraint the hold rides on.
 */
class BookingConcurrencyTest {

    static final String URL = System.getenv().getOrDefault("DB_URL", "jdbc:postgresql://localhost:5434/postgres");
    static final String DB_USER = System.getenv().getOrDefault("DB_USER", "postgres");
    static final String DB_PASSWORD = System.getenv().getOrDefault("DB_PASSWORD", "postgres");

    private final BookingService service = newService();
    private final JdbcTemplate jdbc = newJdbc();

    private static JdbcTemplate newJdbc() {
        return new JdbcTemplate(new DriverManagerDataSource(URL, DB_USER, DB_PASSWORD));
    }

    private static BookingService newService() {
        return new BookingService(new BookingRepository(newJdbc()));
    }

    @Test
    void concurrentHold_onlyOneSucceeds() throws Exception {
        UUID inventory = service.createInventory().inventoryId();

        int threads = 20;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        AtomicInteger success = new AtomicInteger();
        AtomicInteger conflict = new AtomicInteger();
        AtomicInteger other = new AtomicInteger();
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);

        for (int i = 0; i < threads; i++) {
            pool.submit(() -> {
                try {
                    start.await();
                    service.hold(UUID.randomUUID(), new Dtos.HoldRequest(inventory, UUID.randomUUID()));
                    success.incrementAndGet();
                } catch (ResponseStatusException e) {
                    if (e.getStatusCode().value() == 409) conflict.incrementAndGet();
                    else other.incrementAndGet();
                } catch (Exception e) {
                    other.incrementAndGet();
                } finally {
                    done.countDown();
                }
            });
        }
        start.countDown();
        assertTrue(done.await(30, TimeUnit.SECONDS), "hold round timed out");
        pool.shutdownNow();

        assertEquals(0, other.get(), "no unexpected errors");
        assertEquals(1, success.get(), "exactly one hold wins the single seat");
        assertEquals(threads - 1, conflict.get(), "everyone else gets 409");
        assertEquals(0, service.availability(inventory).available(), "seat is now held");
    }

    @Test
    void lifecycle_holdConfirmCancel() {
        UUID inventory = service.createInventory().inventoryId();
        UUID user = UUID.randomUUID();

        Dtos.BookingResponse held = service.hold(UUID.randomUUID(), new Dtos.HoldRequest(inventory, user));
        assertEquals("HELD", held.status());
        assertEquals(0, service.availability(inventory).available());

        assertEquals("BOOKED", service.confirm(held.bookingId()).status());
        assertEquals("BOOKED", service.confirm(held.bookingId()).status(), "confirm is idempotent");
        assertEquals(0, service.availability(inventory).available());

        // CANCELLED is terminal for the booking, not the resource: cancel frees it for re-booking.
        assertEquals("CANCELLED", service.cancel(held.bookingId()).status());
        assertEquals(1, service.availability(inventory).available(), "cancel frees the resource");
        assertEquals("HELD",
                service.hold(UUID.randomUUID(), new Dtos.HoldRequest(inventory, UUID.randomUUID())).status(),
                "resource is bookable again after cancel");
    }

    @Test
    void hold_sameIdempotencyKey_returnsSameBookingNoDuplicate() {
        UUID inventory = service.createInventory().inventoryId();
        UUID key = UUID.randomUUID();
        UUID user = UUID.randomUUID();

        Dtos.BookingResponse first = service.hold(key, new Dtos.HoldRequest(inventory, user));
        Dtos.BookingResponse replay = service.hold(key, new Dtos.HoldRequest(inventory, user));

        assertEquals(key, first.bookingId(), "booking id is the idempotency key");
        assertEquals(first.bookingId(), replay.bookingId(), "same key -> same booking");
        // A different key finds the resource already held -> the replay created no extra hold.
        ResponseStatusException e = assertThrows(ResponseStatusException.class,
                () -> service.hold(UUID.randomUUID(), new Dtos.HoldRequest(inventory, UUID.randomUUID())));
        assertEquals(409, e.getStatusCode().value(), "resource held by the single booking, not duplicated");
    }

    @Test
    void confirm_withExpiredHold_fails() {
        UUID inventory = service.createInventory().inventoryId();
        Dtos.BookingResponse held = service.hold(UUID.randomUUID(), new Dtos.HoldRequest(inventory, UUID.randomUUID()));

        // Force the hold window into the past instead of waiting 10 minutes.
        jdbc.update("UPDATE pgjava.resources_locks SET lock_period = " +
                "tstzrange(now() - interval '20 min', now() - interval '10 min', '[)') WHERE booking_id = ?::uuid",
                held.bookingId());

        assertEquals("EXPIRED", service.get(held.bookingId()).status());
        ResponseStatusException e = assertThrows(ResponseStatusException.class,
                () -> service.confirm(held.bookingId()));
        assertEquals(409, e.getStatusCode().value());
        assertEquals(1, service.availability(inventory).available(), "expired hold frees the seat");
    }

    @Test
    void concurrentConfirm_idempotentNoError() throws Exception {
        UUID inventory = service.createInventory().inventoryId();
        UUID bookingId = service.hold(UUID.randomUUID(), new Dtos.HoldRequest(inventory, UUID.randomUUID())).bookingId();

        int threads = 16;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        AtomicInteger booked = new AtomicInteger();
        AtomicInteger other = new AtomicInteger();
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);

        for (int i = 0; i < threads; i++) {
            pool.submit(() -> {
                try {
                    start.await();
                    if ("BOOKED".equals(service.confirm(bookingId).status())) booked.incrementAndGet();
                    else other.incrementAndGet();
                } catch (Exception e) {
                    other.incrementAndGet();
                } finally {
                    done.countDown();
                }
            });
        }
        start.countDown();
        assertTrue(done.await(30, TimeUnit.SECONDS), "confirm round timed out");
        pool.shutdownNow();

        assertEquals(0, other.get(), "concurrent confirm must never error");
        assertEquals(threads, booked.get(), "every concurrent confirm reports BOOKED idempotently");
    }

    @Test
    void cancel_onlyConfirmedBookings() {
        UUID inventory = service.createInventory().inventoryId();
        Dtos.BookingResponse held = service.hold(UUID.randomUUID(), new Dtos.HoldRequest(inventory, UUID.randomUUID()));

        ResponseStatusException e = assertThrows(ResponseStatusException.class,
                () -> service.cancel(held.bookingId()));
        assertEquals(409, e.getStatusCode().value(), "cannot cancel a mere hold");
    }
}
