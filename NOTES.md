# Журнал работ

## ЛР1

Сборщик и инфраструктурные модули реализованы на C#/.NET. Фактические замеры выполняются после подключения слоя данных стенда.

## ЛР2

- Схема Avro: `schemas/event.avsc`.
- Эволюция: `schemas/event.v2.avsc`, добавлено поле `source` с default `gharchive`.
- Проверка: `check-schema`.
- Конвертация: `to-parquet`, партиционирование по `event_date`.
- Повторный запуск удаляет целевой каталог и создаёт его заново.
- Замеры времени и объёма будут внесены после запуска на собственных данных.

## Проверка ЛР1–ЛР2

- `dotnet build src/Collector/Collector.csproj --no-restore` — успешно, 0 ошибок.
- `check-schema` на контрольном файле: 28 208 событий, 0 ошибок; Avro v1 читается схемой v2 благодаря `source=gharchive` по умолчанию.
- После исправления `check-schema` также проверяет v2 → v1: `reverseChecks=28208`, лишнее поле `source` корректно игнорируется.
- Сборщик учитывает `COLLECTOR_RAW_LIMIT_GB` (по умолчанию 20 GB) и не фиксирует час, если запись превысит лимит.
- В текущем локальном снимке обязательные замеры суточного потока, восстановления после перезапуска, лимита 20 GB и проверка дублей не являются воспроизводимыми без стенда и должны быть выполнены на нём.

## ЛР3

- Слои: `raw.stream`, `raw.history`, `clean.events`; временная партиция — UTC `event_date`.
- Правила очистки: удалить пустые обязательные поля, привести время к UTC, дедуплицировать по `event_key` с последним `event_time`; сырьё D+1 читается для поздних событий D.
- Скрипты: `jobs/clean.sql`, `jobs/retention.py`. Проверка retention: `python jobs/retention.py --root data/lake/clean/events --days 2 --dry-run`.
- Для стенда требуется выполнить копирование в Garage и `EXPLAIN ANALYZE` с/без предиката партиции.
- Локальная C#-проверка: `dotnet run --project src/Collector/Collector.csproj -- clean-local`; результат — `data/lake/clean/events/event_date=...`.

## ЛР4

- Целевая таблица: `lake.clean.events`, Iceberg, скрытое партиционирование `days(event_time)`.
- Идемпотентная загрузка периода: `jobs/iceberg_load.sql`; обслуживание снимков, откат, компакция и expire: `jobs/maintenance.sql`.
- Для стенда требуется зафиксировать числа файлов/байт до и после отсечения, компакции и expire; локально Lakekeeper/StarRocks не подключены.

## ЛР5

- `stg` — приём сырья, `core` — нормализованные факты, `mart` — витрина и агрегаты.
- Загрузка: `jobs/stg_load.sql` и `jobs/mart_load.sql`; повтор суток заменяет партицию.
- Витрина: факт `mart.fact_events`, измерение репозитория SCD2 `mart.dim_repository`, агрегат `mart.events_hourly_mv`.
- Вопросы для Superset: динамика событий по часам (линейный график), распределение по типу события (столбцы), топ репозиториев (горизонтальные столбцы). Время и объём трёх путей вносятся после запуска DuckDB, StarRocks и ClickHouse на стенде.

## ЛР6

- Kafka topic: `github-events`, 3 партиции; ключ — `event_key`.
- Реестр: subject `github-events-value`, схема `event.v2.avsc`, совместимость `BACKWARD`.
- Несовместимая схема: `schemas/event.incompatible.avsc`; проверка — `python jobs/register_schema.py`, ожидаемый ответ регистрации — HTTP 409.
- Отправка: `dotnet run --project src/Collector/Collector.csproj -- produce`; повтор: `... -- replay`.
- Sink: `dotnet run --project src/Collector/Collector.csproj -- sink`; группа `sink`, результат — `raw.topic` в Parquet.
- Lag, сверка ключей и распределение по партициям фиксируются после запуска Kafka.

## ЛР7

- Пакетный агрегат: `dotnet run --project src/Collector/Collector.csproj -- aggregate-csharp YYYY-MM-DD`; результат — локальный Parquet-эквивалент `lake.clean.events_hourly`.
- Dagster: `dags/pipeline.py`, суточные партиции, расписание `01:30 UTC`.
- Проверки качества: freshness, обязательные поля и диапазоны; критические нарушения останавливают материализацию.
- Стадии Spark, shuffle, partition pruning и объём чтения заполняются по `explain("formatted")` и Spark UI.

## ЛР8

- Поток: `dotnet run --project src/Collector/Collector.csproj -- stream-csharp`, окно 5 минут, watermark 15 минут, append в Parquet-слой, checkpoint `data/stream/state.json`.
- Медиана/p95/p99 задержки источника и обоснование размеров окна/watermark добавляются после суточного замера.
- Позднее событие, сверка с ЛР7 и восстановление после перезапуска фиксируются по журналу Spark и таблице `lake.clean.events_rt`.

## ЛР9

- Вопрос: как менялось число событий по типам между датами за всю историю?
- Запрос DuckDB: `jobs/research.sql`; результаты StarRocks/ClickHouse и медианы трёх запусков добавляются после измерения.

## Текущая доработка

Путь для сдачи использует сервисы варианта: Garage, Iceberg/Lakekeeper, StarRocks, Spark, Dagster, ClickHouse и Superset. Локальные C#-агрегаты не заменяют Spark и Dagster. Порог свежести 120 минут и окно/watermark потока являются предварительными настройками; они требуют измерения и обоснования на данных своего источника. Измерения и приёмка стенда ещё не выполнены.
