-- DuckDB: set variable day before executing this file. Sources are arrival days D and D+1.
CREATE OR REPLACE TEMP TABLE clean_day AS
WITH source AS (
    SELECT event_key::VARCHAR AS event_key,
           CAST(event_time AS TIMESTAMPTZ) AS event_time,
           CAST(payload AS JSON)::VARCHAR AS payload,
           CAST(event_time AS DATE) AS event_date
    FROM read_json_auto([
        's3://lake/raw/*/dt=' || getvariable('day') || '/**/*.jsonl.gz',
        's3://lake/raw/*/dt=' || (getvariable('day') + 1) || '/**/*.jsonl.gz'
    ], union_by_name=true, hive_partitioning=false)
), ranked AS (
    SELECT *, row_number() OVER (PARTITION BY event_key ORDER BY event_time DESC) AS rn
    FROM source
    WHERE event_date = getvariable('day') AND event_key IS NOT NULL AND event_key <> ''
      AND event_time IS NOT NULL
      AND json_extract_string(payload, '$.type') IN ('PullRequestEvent', 'IssuesEvent', 'IssueCommentEvent')
)
SELECT event_key, event_time, payload, event_date FROM ranked WHERE rn = 1;

COPY clean_day TO 's3://lake/clean/events'
(FORMAT PARQUET, PARTITION_BY (event_date), COMPRESSION ZSTD, OVERWRITE_OR_IGNORE true);
