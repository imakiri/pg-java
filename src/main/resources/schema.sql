-- Postgres reserves the "pg_" prefix for system schemas, so "pg_java" is rejected; using "pgjava".
CREATE SCHEMA IF NOT EXISTS pgjava;

CREATE TABLE IF NOT EXISTS pgjava.hello
(
    id         BIGSERIAL PRIMARY KEY,
    user_agent TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE EXTENSION IF NOT EXISTS btree_gist;

create table if not exists pgjava.users
(
    user_idx int8 PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    user_id  varchar NOT NULL UNIQUE
);

-- A "resource" row is the bookable unit; the API calls it an inventory and its resource_id
-- is the API inventoryId. Capacity 1, guarded by the exclusion lock below.
create table if not exists pgjava.resources
(
    resource_idx int8 PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    resource_id  varchar NOT NULL UNIQUE DEFAULT gen_random_uuid()::text
);

create table if not exists pgjava.resources_locks
(
    user_idx     int8      NOT NULL REFERENCES pgjava.users (user_idx),
    resource_idx int8      NOT NULL REFERENCES pgjava.resources (resource_idx),
    booking_id   uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    lock_period  tstzrange NOT NULL,
    CONSTRAINT resources_locks_key EXCLUDE USING gist (resource_idx WITH =, lock_period WITH &&)
);

-- Serialize inserts per resource: without this, two concurrent inserts on the same
-- resource both speculatively insert then recheck the GiST exclusion constraint and
-- wait on each other -> deadlock (40P01). Taking FOR UPDATE on the resources row first
-- forces a FIFO queue per resource (one row lock per insert txn, so no lock cycle),
-- turning would-be deadlocks into clean exclusion_violation (23P01) rejections.
-- Body as a single-quoted literal (not $$): Spring's spring.sql.init script splitter has no
-- dollar-quote support and would cut the function at the first inner ';'. It does skip ';'
-- inside '...' literals, so this stays one statement for both Spring and psql.
create or replace function pgjava.resources_locks_serialize() returns trigger
    language plpgsql as
'begin
    perform 1 from pgjava.resources where resource_idx = new.resource_idx for update;
    return new;
end;';

create or replace trigger resources_locks_serialize
    before insert
    on pgjava.resources_locks
    for each row
execute function pgjava.resources_locks_serialize();

-- A confirmed booking carries the same booking_id the hold produced (FK to the hold).
-- CANCELLED is terminal for the BOOKING, not the resource: a cancelled resource frees and can
-- be booked again (a new booking_id), so there is NO unique index on resource_idx (multiple
-- historical booked rows per resource are expected). Double-booking is prevented upstream by
-- the hold's exclusion lock: you must hold before you confirm, and two live holds are impossible.
create table if not exists pgjava.resources_booked
(
    user_idx     int8        NOT NULL REFERENCES pgjava.users (user_idx),
    resource_idx int8        NOT NULL REFERENCES pgjava.resources (resource_idx),
    booking_id   uuid PRIMARY KEY REFERENCES pgjava.resources_locks (booking_id),
    booked_at    timestamptz NOT NULL DEFAULT now()
);

-- TODO add trigger check before insertion - if lock is up then proceed, if not - lock again then proceed, if failed to lock again - raise error
-- TODO there is edge case when a booked insertion happens after lock release and someone else already acquired lock for the same resource then we should reject late/expired booking insertion

-- TODO maybe add lock_period update to set end date to null making it indefinitely long

create table if not exists pgjava.bookings_canceled
(
    booking_id          uuid PRIMARY KEY REFERENCES pgjava.resources_booked (booking_id),
    booking_canceled_at timestamptz NOT NULL DEFAULT now()
);

-- TODO when we book, then cancel before 10 min timeout we should release the lock ahead of time(actually its already done in code)
-- TODO add select for update then update end date of lock_period

-- insert into pgjava.users(user_id) values ('test-user');
-- insert into pgjava.users(user_id) values ('test-user-2');
-- insert into pgjava.resources(resource_id) values ('test-resource');
--
-- insert into pgjava.resources_locks(user_idx, resource_idx, lock_period)
-- values (1, 1, tstzrange(now(), now() + '10 min'::interval, '[)'));
--
-- insert into pgjava.resources_locks(user_idx, resource_idx, lock_period)
-- values (2, 1, tstzrange(now(), now() + '10 min'::interval, '[)'));