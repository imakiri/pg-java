-- Postgres reserves the "pg_" prefix for system schemas, so "pg_java" is rejected; using "pgjava".
CREATE SCHEMA IF NOT EXISTS pgjava;
CREATE TABLE IF NOT EXISTS pgjava.hello (
    id         BIGSERIAL PRIMARY KEY,
    user_agent TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
