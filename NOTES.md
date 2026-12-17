# Журнал работ

## ЛР1

Сборщик на C#/.NET запущен на стенде для варианта 001; зафиксированы часовой результат и 169 файлов. Суточная скорость/объём, восстановление после перезапуска и отдельная проверка raw limit ещё требуют замера (см. фактические запуски ниже).

## ЛР2

- Схема Avro: `schemas/event.avsc`.
- Эволюция: `schemas/event.v2.avsc`, добавлено поле `source` с default `gharchive`.
- Проверка: `check-schema`.
- Конвертация: `to-parquet`, партиционирование по `event_date`.
- Повторный запуск удаляет целевой каталог и создаёт его заново.
- На стенде обработано 462 861 событий и записано 168 Parquet-файлов; фактические результаты и оставшаяся проверка идемпотентности приведены ниже.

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
- Копирование в Garage и `EXPLAIN ANALYZE` с/без предиката выполнены; фактические замеры приведены ниже.
- Локальная C#-проверка: `dotnet run --project src/Collector/Collector.csproj -- clean-local`; результат — `data/lake/clean/events/event_date=...`.

## ЛР4

- Целевая таблица: `lake.clean.events`, Iceberg, скрытое партиционирование `days(event_time)`.
- Идемпотентная загрузка периода: `jobs/iceberg_load.sql`; обслуживание снимков, откат, компакция и expire: `jobs/maintenance.sql`.
- На стенде проверены StarRocks, снимки Iceberg, rollback, compaction, expire и schema evolution. Фактические числа файлов/байт и оставшееся замечание по общему object count указаны ниже.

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

Путь для сдачи использует сервисы варианта: Garage, Iceberg/Lakekeeper, StarRocks, Spark, Dagster, ClickHouse и Superset. Локальные C#-агрегаты не заменяют Spark и Dagster. Порог свежести 120 минут и окно/watermark потока являются предварительными настройками; они требуют измерения и обоснования на данных своего источника. Полная приёмка стенда ещё не завершена; фактические результаты выполненных запусков приведены ниже.

## Фактические запуски стенда — 2026-12-17

### Подготовка стенда

- Рабочая копия официального стенда: `~/stand` в Ubuntu WSL2. Docker Engine 29.1.3, Docker Compose 2.40.3.
- Вариант 001: GH Archive, фильтр `PullRequestEvent,IssuesEvent,IssueCommentEvent`; сборщик запущен в .NET 9 контейнере.
- Сначала `to-parquet` завершился с `Access to the path '/app/data' is denied`. Вывод перенесён в доступный bind mount `/data/duckdb/parquet/events`; контейнер работает от UID 1000. Повторная сборка прошла.
- `raw-sync` сначала не видел Garage, так как не был подключён к сети `stand`. После добавления сети загрузка в Garage пошла.
- На диске C: при проверке было 113 GB свободно. Это значение относится к моменту проверки и меняется со временем.

### ЛР1 — сбор

- Сервис `collector` запущен в режиме `record` и оставлен работать в фоне.
- В журнале для часа `2026-12-16T23:00:00Z`: `got=16835`, `kept=2461` после фильтра варианта.
- Перед копированием в Garage найдено 169 файлов `.jsonl.gz` в `raw/history` и `raw/stream`; пользователь подтвердил, что число файлов и маркеров синхронизации сравнялось.
- Полные суточные замеры объёма/скорости и проверка восстановления после перезапуска ещё не выполнены.

### ЛР2 — Avro и Parquet

- `check-schema` на выбранном файле `raw/history/dt=2026-12-16/hour=11/events-2026121611.jsonl.gz`: 3 019 событий, ошибок 0, `reverseChecks=3019`, `jsonBytes=17 924 820`, `avroBytes=17 539 494`.
- Конвертация `to-parquet`: обработано 169 исходных файлов, 7 партиций, записано 462 861 событие.
- Проверка результата на диске: 168 Parquet-файлов, около 905 MB.
- Повторную конвертацию для проверки идемпотентности после фиксации результата ещё выполнить.

### ЛР3 — очистка в Garage и отсечение партиций

- Garage поднят в состоянии `healthy`; `raw-sync` загрузил сырьё в bucket `lake` под префиксом `raw`.
- DuckDB настроен на HTTP endpoint `s3:9000` с `USE_SSL false`. Первая попытка очистки исчерпала память; повтор выполнен с `SET threads=1` и `SET preserve_insertion_order=false`.
- `jobs/clean.sql` выполнен для `day=2026-12-15` и `day=2026-12-14`; созданы две очищенные даты.
- `EXPLAIN ANALYZE` без фильтра: 2 файла, 116 345 строк, HTTP input 128.7 KiB, 3 GET, время 0.0134 s.
- `EXPLAIN ANALYZE` с `event_date = DATE '2026-12-15'`: отсканирован 1 из 2 файлов, 59 005 строк, HTTP input 797 bytes, 1 GET, время 0.0063 s. Это подтверждает pruning по `event_date`; время — единичный запуск, не медиана.
- Разница даёт 57 340 строк за `2026-12-14` (вычислено как 116 345 − 59 005).

### ЛР4 — Iceberg и StarRocks (начало)

- Lakekeeper и StarRocks запущены; в StarRocks создан внешний каталог `lake_ice`, видны namespace `clean` и таблица `events`.
- Iceberg-загрузка для `day=2026-12-15` проверена в DuckDB: `count(*) = 59 005`.
- DuckDB `iceberg_snapshots(lake.clean.events)`: sequence 1, snapshot ID `2652266302041375907`, timestamp `2026-12-17 01:05:30.755`.
- После повторной загрузки DuckDB `iceberg_snapshots(lake.clean.events)` показал sequence 2, snapshot ID `2421771465936356487`, timestamp `2026-12-17 01:16:51.368`. Это контрольный снимок с данными за 14 и 15 декабря; сохранить его как цель для возможного учебного отката.
- Проверка StarRocks `SELECT count(*) FROM lake_ice.clean.events WHERE event_date = '2026-12-15'`: 59 005 строк, первое выполнение заняло 3 min 0.71 sec.
- После загрузки даты `2026-12-14` проверка StarRocks без фильтра вернула 116 345 строк за 0.10 sec; фильтр по `event_time` за `2026-12-15` вернул 59 005 строк за 0.11 sec. Это повторные, прогретые запросы.
- Профиль без фильтра, query ID `c92a74ac-f9b7-11f1-8268-aa4bd4ef1885`: 66 ms; Iceberg выбрал 2 data-файла общим размером 233 889 287 B (223.054 MB), 2 scan ranges. Для `count(*)` профилем использованы file metrics: `RawRowsRead=0`, `ICEBERG_SCAN outputRows=2`.
- Профиль по `event_time` за 15 декабря, query ID `cc0e0ca9-f9b7-11f1-8268-aa4bd4ef1885`: 64 ms; выбран 1 data-файл размером 120 740 009 B (115.147 MB), 1 scan range, 59 005 строк; ScanTime=3.190 ms, GroupChunkRead=1.760 ms, AppIOBytesRead=320.299 KB, RequestBytesRead=257.840 KB.
- Отбор даты сократил число выбранных файлов с 2 до 1, размер выбранных файлов — на 113 149 278 B (примерно 48.4%). Размер data-файла и фактически прочитанные байты — разные метрики.
- Обычный filtered-запрос по `event_date` (query ID `c258cf21-f9b6-11f1-8268-aa4bd4ef1885`) занял 3 min; выбрал 1 файл на 120 740 009 B и вернул/прочитал 59 005 строк. В профиле `AppIOBytesRead=48.052 KB`, `RequestBytesRead=1.570 KB`.
- Профили StarRocks с числом прочитанных файлов/байтов, rollback, compaction, expire snapshots и schema evolution выполнены. Нужно отдельно завершить контрольный сценарий «повторить сутки без удаления» из `docs/VERIFY-LABS-3-5.md` и зафиксировать общий object count Garage до/после expire, если требуется строго закрыть этот пункт.
- Создан `bigdata-stand/conf/spark/spark-defaults.conf` для Iceberg REST/Lakekeeper и Garage S3 с переменными из `.env`; файл скопирован в `~/stand/conf/spark/`.
- Образ Spark 3.5.9/Iceberg собран. Проверка `/opt/spark/bin/spark-sql -e 'SHOW NAMESPACES IN lake'` успешна: namespace `clean` виден. Запуск команды `spark-sql` без полного пути в образе не сработал (`not found`), поэтому используйте `/opt/spark/bin/spark-sql`.
- Spark SQL подтвердил исходный объём `lake.clean.events`: 116 345 строк (3.248 s). Таблица `.snapshots`: sequence 1 / ID `2652266302041375907`, parent NULL, `append`, `2026-12-17 01:05:30.755`; sequence 2 / ID `2421771465936356487`, parent `2652266302041375907`, `append`, `2026-12-17 01:16:51.368`.
- Проверен откат Spark Iceberg к snapshot 1: `CALL lake.system.rollback_to_snapshot('clean.events', 2652266302041375907)` вернул таблицу на 59 005 строк.
- Попытка восстановить snapshot 2 через `rollback_to_snapshot` завершилась `not an ancestor of the current state`, как и должно быть после перехода на ветку snapshot 1. Возврат к snapshot 2 выполнен через `set_current_snapshot('clean.events', 2421771465936356487)`; count снова 116 345.
- До compaction Spark Iceberg metadata table `.files`: 2 data-файла, 233 889 287 B суммарно, 116 345 строк.
- Compaction Spark Iceberg: `CALL lake.system.rewrite_data_files(table => 'clean.events', options => map('rewrite-all', 'true'))` завершился за 26.377 s; результат процедуры показал 2 rewritten / 2 added, 233 889 287 B. После: по `.files` 2 файла, 148 730 336 B, 116 345 строк; общий размер уменьшился на 85 158 951 B (~36.4%), число строк и файлов сохранилось. Контрольный `count(*)` — 116 345.
- После compaction таблица `.snapshots` содержала: `2652266302041375907` (append, 01:05:30.755), `2421771465936356487` (append, parent `2652266302041375907`, 01:16:51.368) и `5797311016347429249` (replace, parent `2421771465936356487`, 01:41:40.967; snapshot compaction). Затем snapshot 1 был удалён `expire_snapshots`.
- `expire_snapshots` с cutoff `2026-12-17 01:16:00` и `retain_last=2` выполнен: возвращены счётчики `0 0 0 0 1 0` (удалён один manifest list, data-файлы не удалялись). До операции было 3 снимка, после осталось 2 (`2421771465936356487` и `5797311016347429249`); текущий `count(*)` — 116 345. Позже Garage bucket info показал 196 объектов и 1.2 GB; точное общее число объектов непосредственно до expire не снималось, но процедура отчитала удаление ровно одного manifest list.
- Перед эволюцией схемы `DESCRIBE lake.clean.events` показал поля `event_key STRING`, `event_time TIMESTAMP`, `payload STRING`, `event_date DATE`, partition `days(event_time)`; поля `source` нет. Зафиксированы два live data-файла: дата 2026-12-14, 71 874 674 B; дата 2026-12-15, 76 855 662 B (всего 148 730 336 B). Пути сохранены в выводе пользователя; далее добавить `source STRING` через Iceberg schema evolution и проверить, что эти пути/размеры не поменялись, а старые строки возвращают NULL.
- Эволюция схемы выполнена: `ALTER TABLE lake.clean.events ADD COLUMN source STRING`. Проверка показала `rows=116345`, `populated_source=0`, `empty_source=116345`; пути и размеры обоих файлов совпали с исходными (71 874 674 B и 76 855 662 B). Колонка добавлена метаданными без переписывания data-файлов; default Avro `gharchive` не материализуется в уже записанные Parquet строки.
- Контрольная ошибочная повторная загрузка без удаления проверена в Spark: `VERSION AS OF 5797311016347429249` подтвердил перед вставкой 116 345 строк; повторный `INSERT INTO ... SELECT ... WHERE event_date = DATE '2026-12-15'` добавил 59 005 строк, текущий count вырос до 175 350.
- Откат ошибочной повторной вставки выполнен: `rollback_to_snapshot` вернул current snapshot ID `5797311016347429249`; контрольный `count(*)` снова 116 345 строк.
