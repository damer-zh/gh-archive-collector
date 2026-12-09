-- lake_ice is the ClickHouse DataLakeCatalog database created on the stand.
CREATE DATABASE IF NOT EXISTS mart;
CREATE TABLE IF NOT EXISTS mart.events_hourly (
    event_date Date, event_hour DateTime64(3, 'UTC'), event_type String,
    events UInt64, unique_repositories UInt64, avg_repo_id Nullable(Float64)
) ENGINE = MergeTree PARTITION BY event_date ORDER BY (event_date, event_hour, event_type);
ALTER TABLE mart.events_hourly DROP PARTITION {day:Date};
INSERT INTO mart.events_hourly SELECT event_date, event_hour, event_type, events, unique_repositories, avg_repo_id
FROM lake_ice.`clean.events_hourly` WHERE event_date = {day:Date};
