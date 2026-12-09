-- DuckDB, with the lake catalog attached and variable day set by the caller.
CREATE SCHEMA IF NOT EXISTS lake.clean;
CREATE TABLE IF NOT EXISTS lake.clean.events (
  event_key VARCHAR, event_time TIMESTAMPTZ, payload VARCHAR, event_date DATE
) PARTITIONED BY (day(event_time));
DELETE FROM lake.clean.events WHERE event_date = getvariable('day');
INSERT INTO lake.clean.events
SELECT event_key, event_time, payload, event_date
FROM read_parquet('s3://lake/clean/events/event_date=' || getvariable('day') || '/*.parquet', hive_partitioning=true)
WHERE event_date = getvariable('day');
