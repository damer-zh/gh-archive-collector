-- ЛР5, ClickHouse: stg -> core -> mart, повторяемо для суток.
CREATE DATABASE IF NOT EXISTS core;
CREATE DATABASE IF NOT EXISTS mart;
CREATE TABLE IF NOT EXISTS core.events AS stg.events ENGINE = MergeTree
PARTITION BY event_date ORDER BY (event_date, event_time, event_key);
CREATE TABLE IF NOT EXISTS mart.dim_repository (
  repository_id UInt64, repository_name String, valid_from DateTime64(3, 'UTC'), valid_to DateTime64(3, 'UTC')
) ENGINE = MergeTree ORDER BY (repository_id, valid_from);
CREATE TABLE IF NOT EXISTS mart.fact_events AS core.events ENGINE = MergeTree
PARTITION BY event_date ORDER BY (event_date, event_time, event_key);
ALTER TABLE mart.fact_events DROP PARTITION 'TARGET_DAY';
INSERT INTO mart.fact_events SELECT * FROM core.events WHERE event_date = 'TARGET_DAY';
CREATE MATERIALIZED VIEW IF NOT EXISTS mart.events_hourly_mv
ENGINE = SummingMergeTree ORDER BY (event_date, event_hour)
AS SELECT event_date, toStartOfHour(event_time) AS event_hour, count() AS events
FROM mart.fact_events GROUP BY event_date, event_hour;
