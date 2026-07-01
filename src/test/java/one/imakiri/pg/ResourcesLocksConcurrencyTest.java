package one.imakiri.pg;

import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Concurrency test for pgjava.resources_locks. The table has a GiST exclusion
 * constraint EXCLUDE (resource_idx WITH =, lock_period WITH &&), so Postgres
 * itself must guarantee that no two overlapping locks exist on one resource.
 *
 * 100 users start simultaneously and each tries to lock all 10 resources for a
 * 5-second window. Autocommit single-statement inserts: the winner has already
 * committed when losers hit the row, so a loser gets SQLSTATE 23P01
 * (exclusion_violation), never a deadlock.
 *
 * ponytail: plain JDBC, no Spring context. Live connections capped at CONCURRENCY
 * to stay under Postgres max_connections; all 100 users still run.
 */
class ResourcesLocksConcurrencyTest {

    static final int USERS = 100;
    static final int RESOURCES = 10;
    static final int LOCK_SECONDS = 5;
    // ponytail: cap live connections below Postgres max_connections (100). All 100
    // users still run; inserts land inside the 5s window so contention holds regardless.
    static final int CONCURRENCY = 50;

    static final String URL = System.getenv().getOrDefault("DB_URL", "jdbc:postgresql://localhost:5434/postgres");
    static final String DB_USER = System.getenv().getOrDefault("DB_USER", "postgres");
    static final String DB_PASSWORD = System.getenv().getOrDefault("DB_PASSWORD", "postgres");

    static final String INSERT_LOCK =
            "INSERT INTO pgjava.resources_locks(user_idx, resource_idx, lock_period) " +
            "VALUES (?, ?, tstzrange(now(), now() + make_interval(secs => ?), '[)'))";

    private Connection connect() throws SQLException {
        return DriverManager.getConnection(URL, DB_USER, DB_PASSWORD);
    }

    @Test
    void hundredUsersContendForTenResources() throws Exception {
        long[] userIds;
        long[] resourceIds;

        // Setup: clean lock table, create fresh users/resources (unique-name safe on re-run).
        try (Connection c = connect(); Statement st = c.createStatement()) {
            st.execute("TRUNCATE pgjava.resources_locks, pgjava.resources_booked, pgjava.bookings_canceled");
            String tag = "conc-" + System.nanoTime();
            userIds = insertReturning(c, "pgjava.users", "user_id", tag + "-u", USERS, "user_idx");
            resourceIds = insertReturning(c, "pgjava.resources", "resource_id", tag + "-r", RESOURCES, "resource_idx");
        }

        // Phase 1: mutual exclusion. All 100 fire at once; per resource exactly one
        // wins the 5s window, the rest are rejected with 23P01.
        Round r1 = runRound(userIds, resourceIds);
        assertEquals(List.of(), r1.unexpected, "only exclusion_violation (23P01) allowed as failure");
        assertEquals(0, r1.deadlocked.get(), "trigger must serialize per resource: no deadlocks");
        assertTrue(r1.rejected.get() > 0, "expected contention: some inserts must be rejected");
        assertTrue(r1.succeeded.get() >= RESOURCES, "each resource should be won at least once");
        assertEquals(0, activeOverlaps(), "no resource may hold >1 active lock");

        // Phase 2: expiry liberation. Wait past the 5s window; the old locks are now
        // expired (non-overlapping), so a second round must find fresh winners.
        Thread.sleep((LOCK_SECONDS + 1) * 1000L);
        Round r2 = runRound(userIds, resourceIds);
        assertEquals(List.of(), r2.unexpected, "only exclusion_violation (23P01) allowed as failure");
        assertEquals(0, r2.deadlocked.get(), "trigger must serialize per resource: no deadlocks");
        assertTrue(r2.succeeded.get() >= RESOURCES, "expired locks must free resources for new winners");
        assertEquals(0, activeOverlaps(), "no resource may hold >1 active lock after expiry round");
    }

    private static final class Round {
        final AtomicInteger succeeded = new AtomicInteger();
        final AtomicInteger rejected = new AtomicInteger();   // 23P01 exclusion_violation
        final AtomicInteger deadlocked = new AtomicInteger();  // 40P01 deadlock_detected
        final List<String> unexpected = new ArrayList<>(); // synchronized on add
    }

    private Round runRound(long[] userIds, long[] resourceIds) throws InterruptedException {
        Round round = new Round();
        ExecutorService pool = Executors.newFixedThreadPool(CONCURRENCY);
        CountDownLatch gate = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(USERS);

        for (long userId : userIds) {
            pool.submit(() -> {
                try (Connection c = connect()) {
                    c.setAutoCommit(true);
                    gate.await(); // release all at once for maximum overlap
                    try (PreparedStatement ps = c.prepareStatement(INSERT_LOCK)) {
                        for (long resourceId : resourceIds) {
                            ps.setLong(1, userId);
                            ps.setLong(2, resourceId);
                            ps.setInt(3, LOCK_SECONDS);
                            try {
                                ps.executeUpdate();
                                round.succeeded.incrementAndGet();
                            } catch (SQLException e) {
                                // 23P01 exclusion_violation: resource already locked for the window (clean reject).
                                // 40P01 deadlock_detected: should not happen now that the BEFORE INSERT trigger
                                // serializes per resource via SELECT ... FOR UPDATE; asserted to be 0 below.
                                if ("23P01".equals(e.getSQLState())) {
                                    round.rejected.incrementAndGet();
                                } else if ("40P01".equals(e.getSQLState())) {
                                    round.deadlocked.incrementAndGet();
                                } else {
                                    synchronized (round.unexpected) {
                                        round.unexpected.add(e.getSQLState() + ": " + e.getMessage());
                                    }
                                }
                            }
                        }
                    }
                } catch (Exception e) {
                    synchronized (round.unexpected) {
                        round.unexpected.add("conn: " + e.getMessage());
                    }
                } finally {
                    done.countDown();
                }
            });
        }

        gate.countDown();
        // Generous: heavy exclusion contention + PG's 1s deadlock_timeout per blocked wait.
        assertTrue(done.await(180, TimeUnit.SECONDS), "round did not finish in time");
        pool.shutdownNow();
        return round;
    }

    /** Count of resources that currently hold more than one live lock. Must always be 0. */
    private int activeOverlaps() throws SQLException {
        String sql = "SELECT count(*) FROM (" +
                "  SELECT resource_idx FROM pgjava.resources_locks" +
                "  WHERE lock_period @> now()" +
                "  GROUP BY resource_idx HAVING count(*) > 1" +
                ") t";
        try (Connection c = connect(); Statement st = c.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getInt(1);
        }
    }

    private long[] insertReturning(Connection c, String table, String nameCol, String prefix, int n, String idCol)
            throws SQLException {
        long[] ids = new long[n];
        String sql = "INSERT INTO " + table + "(" + nameCol + ") VALUES (?) RETURNING " + idCol;
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            for (int i = 0; i < n; i++) {
                ps.setString(1, prefix + "-" + i);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    ids[i] = rs.getLong(1);
                }
            }
        }
        return ids;
    }
}
