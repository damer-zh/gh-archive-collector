-- Контрольный SQL-вариант ЛР2 для DuckDB в контейнере стенда.
-- Основной путь проекта выполняется командой: dotnet run -- to-parquet
CREATE OR REPLACE TABLE events_typed AS
SELECT
    event_key::VARCHAR AS event_key,
    epoch_ms(CAST(event_time AS TIMESTAMP))::BIGINT AS event_time,
    CAST(payload AS JSON)::VARCHAR AS payload,
    CAST(event_time AS DATE) AS event_date
FROM read_json_auto('/data/raw/**/*.jsonl.gz', union_by_name = true);

COPY events_typed TO '/data/duckdb/parquet/events'
(FORMAT PARQUET, PARTITION_BY (event_date), OVERWRITE_OR_IGNORE);
