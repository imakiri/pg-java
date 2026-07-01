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

create table if not exists pgjava.resources
(
    resource_idx int8 PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    resource_id  varchar NOT NULL UNIQUE
);

create table if not exists pgjava.resources_locks
(
    user_idx     int8      NOT NULL REFERENCES pgjava.users (user_idx),
    resource_idx int8      NOT NULL REFERENCES pgjava.resources (resource_idx),
    lock_idx     int8 PRIMARY KEY GENERATED ALWAYS AS IDENTITY,
    lock_period  tstzrange NOT NULL,
    CONSTRAINT resources_locks_key EXCLUDE USING gist (resource_idx WITH =, lock_period WITH &&)
);

-- Serialize inserts per resource: without this, two concurrent inserts on the same
-- resource both speculatively insert then recheck the GiST exclusion constraint and
-- wait on each other -> deadlock (40P01). Taking FOR UPDATE on the resources row first
-- forces a FIFO queue per resource (one row lock per insert txn, so no lock cycle),
-- turning would-be deadlocks into clean exclusion_violation (23P01) rejections.
create or replace function pgjava.resources_locks_serialize() returns trigger
    language plpgsql as
$$
begin
    perform 1 from pgjava.resources where resource_idx = new.resource_idx for update;
    return new;
end;
$$;

create or replace trigger resources_locks_serialize
    before insert
    on pgjava.resources_locks
    for each row
execute function pgjava.resources_locks_serialize();

create table if not exists pgjava.resources_booked
(
    user_idx     int8        NOT NULL REFERENCES pgjava.users (user_idx),
    resource_idx int8        NOT NULL REFERENCES pgjava.resources (resource_idx),
    booking_id   uuid PRIMARY KEY     DEFAULT gen_random_uuid(),
    booked_at    timestamptz NOT NULL DEFAULT now()
);

create unique index resources_booked_idx ON pgjava.resources_booked (resource_idx);

create table if not exists pgjava.bookings_canceled
(
    booking_id          uuid        NOT NULL REFERENCES pgjava.resources_booked (booking_id),
    booking_canceled_at timestamptz NOT NULL DEFAULT now()
);

-- insert into pgjava.users(user_id) values ('test-user');
-- insert into pgjava.users(user_id) values ('test-user-2');
-- insert into pgjava.resources(resource_id) values ('test-resource');
--
-- insert into pgjava.resources_locks(user_idx, resource_idx, lock_period)
-- values (1, 1, tstzrange(now(), now() + '10 min'::interval, '[)'));
--
-- insert into pgjava.resources_locks(user_idx, resource_idx, lock_period)
-- values (2, 1, tstzrange(now(), now() + '10 min'::interval, '[)'));