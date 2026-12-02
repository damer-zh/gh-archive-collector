-- ЛР8: ClickHouse представление realtime-результата.
CREATE DATABASE IF NOT EXISTS mart;
CREATE OR REPLACE VIEW mart.events_rt AS
SELECT window_start, window_end, events, unique_events
FROM iceberg('http://CATALOG_ENDPOINT/lake/clean/events_rt');
