STRESS=1 DB_PASSWORD=123 STRESS_ACTORS=2000000 STRESS_RESOURCES=20000 STRESS_CONCURRENCY=256 \
./gradlew cleanTest test --tests one.imakiri.pg.booking.BookingStressTest