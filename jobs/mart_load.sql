-- ClickHouse: run after loading stg for {day:Date}. Re-running replaces that day.
CREATE DATABASE IF NOT EXISTS core;
CREATE DATABASE IF NOT EXISTS mart;
CREATE TABLE IF NOT EXISTS core.events AS stg.events ENGINE = MergeTree
PARTITION BY event_date ORDER BY (event_date, event_time, event_key);
CREATE TABLE IF NOT EXISTS mart.fact_events AS core.events ENGINE = MergeTree
PARTITION BY event_date ORDER BY (event_date, event_time, event_key);
CREATE TABLE IF NOT EXISTS mart.dim_repository (
  repository_id UInt64, activity_class String, valid_from DateTime64(3, 'UTC'), valid_to DateTime64(3, 'UTC')
) ENGINE = MergeTree PARTITION BY toDate(valid_from) ORDER BY (repository_id, valid_from);
CREATE TABLE IF NOT EXISTS mart.dim_event_type (event_type String)
ENGINE = ReplacingMergeTree ORDER BY event_type;
CREATE MATERIALIZED VIEW IF NOT EXISTS mart.events_hourly_mv
ENGINE = SummingMergeTree PARTITION BY event_date ORDER BY (event_date, event_hour, event_type)
AS SELECT event_date, toStartOfHour(event_time) AS event_hour,
          JSONExtractString(payload, 'type') AS event_type, count() AS events
FROM mart.fact_events GROUP BY event_date, event_hour, event_type;
ALTER TABLE core.events DROP PARTITION {day:Date};
INSERT INTO core.events SELECT * FROM stg.events WHERE event_date = {day:Date};
ALTER TABLE mart.fact_events DROP PARTITION {day:Date};
ALTER TABLE mart.events_hourly_mv DROP PARTITION {day:Date};
INSERT INTO mart.fact_events SELECT * FROM core.events WHERE event_date = {day:Date};
ALTER TABLE mart.dim_repository DROP PARTITION {day:Date};
INSERT INTO mart.dim_repository
SELECT JSONExtractUInt(payload, 'repo', 'id') AS repository_id,
       multiIf(count() >= 100, 'high', count() >= 10, 'medium', 'low') AS activity_class,
       toDateTime64({day:Date}, 3, 'UTC') AS valid_from,
       toDateTime64(addDays({day:Date}, 1), 3, 'UTC') AS valid_to
FROM core.events WHERE event_date = {day:Date} AND repository_id > 0 GROUP BY repository_id;
INSERT INTO mart.dim_event_type SELECT DISTINCT JSONExtractString(payload, 'type') FROM core.events WHERE event_date = {day:Date};
