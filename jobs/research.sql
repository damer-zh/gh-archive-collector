-- ЛР9: вопрос варианта 001 — как менялось число событий по типам между датами?
SELECT event_date, json_extract_string(payload, '$.type') AS event_type, count(*) AS events
FROM read_parquet('data/lake/clean/events/event_date=*/events.parquet', hive_partitioning=true)
GROUP BY event_date, event_type ORDER BY event_date, events DESC;
