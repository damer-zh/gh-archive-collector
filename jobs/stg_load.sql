-- Replace credentials/placeholders using the stand's secure execution wrapper.
CREATE DATABASE IF NOT EXISTS stg;
CREATE TABLE IF NOT EXISTS stg.events (
  event_key String, event_time DateTime64(3, 'UTC'), payload String, event_date Date
) ENGINE = MergeTree PARTITION BY event_date ORDER BY (event_date, event_time, event_key);
ALTER TABLE stg.events DROP PARTITION {day:Date};
INSERT INTO stg.events
SELECT event_key, event_time, payload, event_date
FROM s3('http://S3_ENDPOINT/lake/clean/events/event_date=TARGET_DAY/*.parquet',
        'S3_ACCESS_KEY', 'S3_SECRET_KEY', 'Parquet');
