# Каталог данных

| Набор | Назначение | Расположение | Производитель | Потребители |
|---|---|---|---|---|
| `raw.stream` | Отфильтрованные события GH Archive, поток | `data/raw/stream/dt=.../hour=.../*.jsonl.gz` | .NET collector | ЛР2+ |
| `raw.history` | Исторический срез GH Archive | `data/raw/history/dt=.../hour=.../*.jsonl.gz` | .NET collector | ЛР2+ |
| `parquet.events` | События с типами схемы и партициями по дате | `data/duckdb/parquet/events/event_date=.../*.parquet` | .NET `to-parquet` | ЛР3+ |
| `raw.stream` (lake) | Копия закрытого потокового сырья | `s3://lake/raw/stream/dt=YYYY-MM-DD/hour=HH/*.jsonl.gz` | collector | DuckDB, ЛР3 |
| `raw.history` (lake) | Копия исторического сырья | `s3://lake/raw/history/dt=YYYY-MM-DD/hour=HH/*.jsonl.gz` | collector | DuckDB, ЛР3 |
| `clean.events` | Очищенные события, дедупликация по `event_key`, UTC | `s3://lake/clean/events/event_date=YYYY-MM-DD/*.parquet` | `jobs/clean.sql` | Iceberg, ClickHouse |
| `lake.clean.events` | Iceberg-таблица очищенных событий; текущая схема `event_key STRING, event_time TIMESTAMP, payload STRING, event_date DATE, source STRING`; скрытая партиция `days(event_time)`; 116 345 строк в текущем состоянии | каталог Lakekeeper, namespace `clean`, `s3://lake` | `jobs/iceberg_load.sql`; schema evolution в Spark | StarRocks, Spark, ЛР5 |
| `stg.events` | Приёмный слой ClickHouse | база `stg`, партиция `event_date` | `jobs/stg_load.sql` | `core.events` |
| `core.events` | Нормализованные факты | база `core`, партиция `event_date` | `jobs/mart_load.sql` | `mart.fact_events` |
| `mart.fact_events` | Факты витрины звёздной схемы | база `mart`, партиция `event_date` | `jobs/mart_load.sql` | Superset |
| `mart.dim_repository` | SCD2-измерение репозитория | база `mart`, `valid_from/valid_to` | `jobs/mart_load.sql` | Superset |
| `mart.events_hourly` | Почасовой агрегат витрины | таблица `mart.events_hourly` | `jobs/hourly_mart_load.sql` из Iceberg | Superset |
| `events` Kafka topic | Avro-сообщения событий, key=`event_key` | Kafka topic `github-events` | collector `produce` | sink, Spark Streaming |
| `raw.topic` | Parquet-копия Kafka-потока по часу | `s3://lake/raw/topic/dt=YYYY-MM-DD/hour=HH/*.parquet` | `jobs/sink.py` | ЛР7–ЛР8 |
| `lake.clean.events_hourly` | Пакетные почасовые агрегаты | Iceberg, partition `event_date` | `jobs/aggregate.py` | `mart.events_hourly`, Superset |
| `lake.clean.events_rt` | Потоковые оконные агрегаты | Iceberg, checkpoint `/home/spark/state` | `jobs/stream.py` | `mart.events_rt`, Superset |
| `mart.events_rt` | Realtime-представление | ClickHouse view | `jobs/realtime_mart.sql` | Superset |

## Соглашение озера

Ключ объекта: `<layer>/<stream-or-history>/dt=YYYY-MM-DD/hour=HH/<stable-file-name>`. Партиции используют UTC. Имя файла содержит исходный час, поэтому повторная загрузка делает PUT в тот же ключ и не создаёт копию. Объекты считаются неизменяемыми; очистка пишет новый ключ слоя `clean`, а не меняет сырьё. Срок хранения: `raw.stream` — 56 суток, `raw.history` — до защиты ЛР5, `clean.events` — до конца семестра. Удаление выполняется `jobs/retention.py`, сначала с `--dry-run`.

## Связи сервисов

`collector -> local raw -> raw-sync -> lake/raw`; `collector produce -> Schema Registry -> Kafka`; `Kafka -> jobs/sink.py -> lake/raw/topic`; `DuckDB -> lake/clean`; `DuckDB/Iceberg -> Lakekeeper`; `StarRocks -> lake.clean.events`; `Spark batch -> lake.clean.events_hourly`; `Spark Streaming -> lake.clean.events_rt`; `ClickHouse -> lake/clean -> stg -> core -> mart`; `Superset -> mart`.

Строки выше описывают целевую конфигурацию; фактическое наличие наборов и связей проверяется после запуска стенда. Копирование в Garage выполняет служба `raw-sync`, только при непустом `COLLECTOR_LAKE_PREFIX`.
