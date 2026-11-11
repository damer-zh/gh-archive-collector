-- ЛР4. Выполняется DuckDB с Iceberg/Lakekeeper extension.
-- PERIOD_START и PERIOD_END подставляются перед запуском.
CREATE NAMESPACE IF NOT EXISTS lake.clean;
CREATE TABLE IF NOT EXISTS lake.clean.events (
  event_key VARCHAR, event_time TIMESTAMP, payload VARCHAR, event_date DATE
) USING iceberg PARTITIONED BY (days(event_time));

DELETE FROM lake.clean.events
WHERE event_time >= TIMESTAMP 'PERIOD_START'
  AND event_time < TIMESTAMP 'PERIOD_END';
INSERT INTO lake.clean.events
SELECT event_key, event_time, CAST(payload AS VARCHAR), event_date
FROM read_parquet('data/lake/clean/events/event_date=*/events.parquet', hive_partitioning=true)
WHERE event_time >= TIMESTAMP 'PERIOD_START'
  AND event_time < TIMESTAMP 'PERIOD_END';
