package one.imakiri.pg.booking;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Load generator, NOT a correctness test. Gated by STRESS=1 so the normal suite never launches it.
 * Needs a running server (./gradlew bootRun) — it drives the real HTTP API.
 *
 * Scenario: N actors contend for R resources with a power-law (Zipf) target distribution. Each actor
 * uses only the two measured API ops — GET availability, then POST hold — and on failure re-picks
 * another resource (bounded attempts). Server-side duration metrics for both ops come from Actuator's
 * http.server.requests (see /actuator/prometheus); this client tallies status counts + a coarse
 * latency histogram to cross-check.
 *
 * Run: STRESS=1 DB_PASSWORD=123 STRESS_ACTORS=2000000 STRESS_RESOURCES=20000 \
 *      ./gradlew test --tests one.imakiri.pg.booking.BookingStressTest
 */
@EnabledIfEnvironmentVariable(named = "STRESS", matches = "1")
class BookingStressTest {

    static int env(String k, int def) {
        String v = System.getenv(k);
        return v == null ? def : Integer.parseInt(v);
    }

    static final String BASE = System.getenv().getOrDefault("BASE_URL", "http://localhost:8080");
    static final int ACTORS = env("STRESS_ACTORS", 2_000_000);
    static final int RESOURCES = env("STRESS_RESOURCES", 20_000);
    static final int CONCURRENCY = env("STRESS_CONCURRENCY", 256);
    static final int ATTEMPTS = env("STRESS_ATTEMPTS", 5);
    static final double ZIPF_SKEW = Double.parseDouble(System.getenv().getOrDefault("STRESS_ZIPF", "1.0"));

    static final String URL = System.getenv().getOrDefault("DB_URL", "jdbc:postgresql://localhost:5434/postgres");
    static final String DB_USER = System.getenv().getOrDefault("DB_USER", "postgres");
    static final String DB_PASSWORD = System.getenv().getOrDefault("DB_PASSWORD", "postgres");

    @Test
    void run() throws Exception {
        // Setup is not a measured op -> bulk-create the resources in one statement, collect their ids.
        JdbcTemplate jdbc = new JdbcTemplate(new DriverManagerDataSource(URL, DB_USER, DB_PASSWORD));
        List<String> ids = jdbc.queryForList(
                "INSERT INTO pgjava.resources(resource_id) SELECT gen_random_uuid()::text " +
                        "FROM generate_series(1, ?) RETURNING resource_id", String.class, RESOURCES);
        String[] resourceIds = ids.toArray(new String[0]);
        double[] zipfCdf = zipfCdf(resourceIds.length, ZIPF_SKEW);

        ExecutorService httpPool = Executors.newFixedThreadPool(CONCURRENCY);
        HttpClient http = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(10))
                .executor(httpPool)
                .build();

        AtomicInteger next = new AtomicInteger();          // actor dispatcher (avoids 2M queued tasks)
        LongAdder success = new LongAdder();               // hold 200
        LongAdder conflict = new LongAdder();              // held-but-lost: 409 on every attempt
        LongAdder unavailable = new LongAdder();           // gave up: a pick reported available=0
        LongAdder error = new LongAdder();                 // unexpected: 4xx (harness bug) / 5xx / exception
        Histogram availLat = new Histogram();
        Histogram holdLat = new Histogram();

        ExecutorService workers = Executors.newFixedThreadPool(CONCURRENCY);
        long t0 = System.nanoTime();
        for (int w = 0; w < CONCURRENCY; w++) {
            workers.submit(() -> {
                java.util.Random rnd = new java.util.Random();
                int i;
                while ((i = next.getAndIncrement()) < ACTORS) {
                    UUID userId = UUID.randomUUID();
                    boolean got = false, quitNoSeat = false;
                    for (int attempt = 0; attempt < ATTEMPTS && !got; attempt++) {
                        String rid = resourceIds[zipfPick(zipfCdf, rnd)];
                        try {
                            long a = System.nanoTime();
                            int avail = availability(http, rid);
                            availLat.record(System.nanoTime() - a);
                            if (avail <= 0) { quitNoSeat = true; break; }  // no seat available -> actor quits

                            long h = System.nanoTime();
                            int status = hold(http, rid, userId);
                            holdLat.record(System.nanoTime() - h);
                            if (status == 200) { success.increment(); got = true; }
                            else if (status == 409) { /* lost the seat to a racer, try any other resource */ }
                            else { error.increment(); got = true; }  // 400/404/5xx = real bug, stop retrying
                        } catch (Exception e) {
                            error.increment();
                            got = true;
                        }
                    }
                    if (!got && quitNoSeat) unavailable.increment();
                    else if (!got) conflict.increment();
                }
            });
        }
        workers.shutdown();
        assertTrue(workers.awaitTermination(2, TimeUnit.HOURS), "stress run timed out");
        long elapsedMs = (System.nanoTime() - t0) / 1_000_000;
        httpPool.shutdownNow();

        long ok = success.sum(), conf = conflict.sum(), unav = unavailable.sum(), err = error.sum();
        System.out.printf("%n=== stress: %d actors / %d resources / zipf=%.2f / conc=%d ===%n",
                ACTORS, RESOURCES, ZIPF_SKEW, CONCURRENCY);
        System.out.printf("elapsed=%.1fs  throughput=%.0f actors/s%n", elapsedMs / 1000.0, ACTORS / (elapsedMs / 1000.0));
        System.out.printf("holds ok=%d  conflict409=%d  unavailable=%d  error=%d%n", ok, conf, unav, err);
        System.out.printf("availability op: %s%n", availLat);
        System.out.printf("hold op:         %s%n", holdLat);
        System.out.println("server-side duration metrics: " + BASE + "/actuator/prometheus (http_server_requests_seconds*)");

        assertTrue(err == 0, "unexpected (non-409) errors -> harness/server bug, see counts above");
        assertTrue(ok > 0, "no holds succeeded -> check server is up and headers/body are correct");
    }

    private static int availability(HttpClient http, String rid) throws Exception {
        HttpResponse<String> r = http.send(
                HttpRequest.newBuilder(URI.create(BASE + "/api/inventory/" + rid + "/availability"))
                        .timeout(Duration.ofSeconds(30)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        if (r.statusCode() != 200) return 0;
        return parseAvailable(r.body());
    }

    /** Returns HTTP status. Fresh idempotency key per attempt; JSON body + content-type (raw client won't set it). */
    private static int hold(HttpClient http, String rid, UUID userId) throws Exception {
        String body = "{\"inventoryId\":\"" + rid + "\",\"userId\":\"" + userId + "\"}";
        HttpResponse<String> r = http.send(
                HttpRequest.newBuilder(URI.create(BASE + "/api/bookings/hold"))
                        .timeout(Duration.ofSeconds(30))
                        .header("Content-Type", "application/json")
                        .header("X-Idempotency-Key", UUID.randomUUID().toString())
                        .POST(HttpRequest.BodyPublishers.ofString(body)).build(),
                HttpResponse.BodyHandlers.ofString());
        return r.statusCode();
    }

    // {"inventoryId":"...","available":N} -> N. No JSON lib in the client on purpose (ponytail).
    private static int parseAvailable(String json) {
        int k = json.indexOf("\"available\":");
        if (k < 0) return 0;
        int i = k + 12, n = 0;
        while (i < json.length() && (json.charAt(i) == ' ')) i++;
        boolean any = false;
        while (i < json.length() && Character.isDigit(json.charAt(i))) { n = n * 10 + (json.charAt(i) - '0'); i++; any = true; }
        return any ? n : 0;
    }

    // Zipf CDF over ranks 1..n with skew s; rank 1 (resourceIds[0]) is the hottest. Built once.
    private static double[] zipfCdf(int n, double s) {
        double[] cdf = new double[n];
        double sum = 0;
        for (int i = 0; i < n; i++) { sum += 1.0 / Math.pow(i + 1, s); cdf[i] = sum; }
        for (int i = 0; i < n; i++) cdf[i] /= sum;
        return cdf;
    }

    private static int zipfPick(double[] cdf, java.util.Random rnd) {
        double u = rnd.nextDouble();
        int lo = 0, hi = cdf.length - 1;
        while (lo < hi) { int mid = (lo + hi) >>> 1; if (cdf[mid] < u) lo = mid + 1; else hi = mid; }
        return lo;
    }

    /** Coarse lock-free latency histogram: log2-microsecond buckets. Good enough for a load-run cross-check. */
    static final class Histogram {
        static final int BUCKETS = 32;
        final LongAdder[] b = new LongAdder[BUCKETS];
        final AtomicLong max = new AtomicLong();
        Histogram() { for (int i = 0; i < BUCKETS; i++) b[i] = new LongAdder(); }

        void record(long nanos) {
            long us = nanos / 1000;
            int idx = us <= 0 ? 0 : Math.min(BUCKETS - 1, 64 - Long.numberOfLeadingZeros(us));
            b[idx].increment();
            max.accumulateAndGet(nanos, Math::max);
        }

        long count() { long c = 0; for (LongAdder a : b) c += a.sum(); return c; }

        // Upper edge of the bucket holding the p-th percentile, in ms. Approximate (log2 buckets).
        double percentileMs(double p) {
            long total = count();
            if (total == 0) return 0;
            long target = (long) Math.ceil(p * total), seen = 0;
            for (int i = 0; i < BUCKETS; i++) {
                seen += b[i].sum();
                if (seen >= target) return (1L << i) / 1000.0;  // bucket i upper edge = 2^i us
            }
            return (1L << (BUCKETS - 1)) / 1000.0;
        }

        @Override public String toString() {
            return String.format("count=%d  p50~%.1fms  p99~%.1fms  max=%.1fms",
                    count(), percentileMs(0.50), percentileMs(0.99), max.get() / 1_000_000.0);
        }
    }
}
