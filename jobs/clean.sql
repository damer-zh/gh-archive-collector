-- ЛР3, DuckDB. Перед запуском замените TARGET_DAY на сутки D (UTC).
-- Скрипт читает D и D+1, потому что поздние события D могут попасть в сырьё D+1.
-- Для стенда значение подставляется оболочкой: sed "s/TARGET_DAY/2024-01-15/g" jobs/clean.sql | duckdb

CREATE OR REPLACE TEMP TABLE clean_day AS
WITH source AS (
    SELECT
        event_key::VARCHAR AS event_key,
        CAST(event_time AS TIMESTAMPTZ) AS event_time,
        CAST(payload AS JSON) AS payload,
        CAST(event_time AS DATE) AS event_date
    FROM read_json_auto('data/raw/{history,stream}/**/*.jsonl.gz', union_by_name = true)
    WHERE CAST(event_time AS DATE) IN (DATE 'TARGET_DAY', DATE 'TARGET_DAY' + INTERVAL 1 DAY)
), ranked AS (
    SELECT *, row_number() OVER (PARTITION BY event_key ORDER BY event_time DESC) AS rn
    FROM source
    WHERE event_date = DATE 'TARGET_DAY'
      AND event_key IS NOT NULL AND event_key <> ''
      AND event_time IS NOT NULL
)
SELECT event_key, event_time, payload, event_date
FROM ranked
WHERE rn = 1;

-- Parquet-файл партиции D заменяется атомарно через временный каталог.
COPY clean_day TO 'data/lake/clean/events/event_date=TARGET_DAY/events.parquet'
(FORMAT PARQUET, COMPRESSION ZSTD, OVERWRITE_OR_IGNORE);
