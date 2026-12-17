# Саммари и инструкция по ЛР1–ЛР4

Инструкция составлена по рабочему проекту и фактическим запускам в официальном стенде курса под Ubuntu WSL2. Команды с `docker compose` выполняются из каталога `~/stand` в WSL, если отдельно не указано иное. Пароли и ключи нужно брать из `~/stand/.env`; не вставляйте их в отчёт, `NOTES.md`, Git или переписку.

## Краткая карта работ

| Работа | Что делаем | Главный результат |
|---|---|---|
| ЛР1 | Собираем события GH Archive в JSONL.GZ | `data/raw/history` и `data/raw/stream` |
| ЛР2 | Проверяем эволюцию Avro и конвертируем JSONL в Parquet | Avro v1/v2 совместимы; Parquet разбит по `event_date` |
| ЛР3 | Копируем raw в Garage, очищаем и дедуплицируем данные | `s3://lake/clean/events/` и доказательство partition pruning |
| ЛР4 | Загружаем Iceberg, читаем из StarRocks и обслуживаем снимки через Spark | `lake.clean.events`, snapshot history, rollback, compaction, expiration, schema evolution |

## Где что находится

- Сборщик .NET: `src/Collector/`.
- Avro-схемы: `schemas/event.avsc` и `schemas/event.v2.avsc`.
- SQL и задания: `jobs/`.
- Подключение Spark к Iceberg и Garage: `bigdata-stand/conf/spark/spark-defaults.conf` в проекте, рабочая копия — `~/stand/conf/spark/spark-defaults.conf`.
- Журнал фактических запусков: [NOTES.md](NOTES.md).
- Каталог наборов данных: [CATALOG.md](CATALOG.md).
- Чек-лист стенда для ЛР3–ЛР5: [docs/VERIFY-LABS-3-5.md](docs/VERIFY-LABS-3-5.md).

## Подготовка один раз

В WSL откройте терминал Ubuntu и перейдите в рабочую копию официального стенда:

```bash
cd ~/stand
docker compose version
docker info --format 'Docker Engine {{.ServerVersion}}'
```

В текущем стенде проверены Docker Engine **29.1.3** и Docker Compose **2.40.3**. Выберите в `.env` согласованные с вариантом Compose-оси. Сейчас используется вариант 001 на GH Archive, Garage, Lakekeeper/Iceberg и StarRocks. Проверенные файлы Compose:

```dotenv
COMPOSE_FILE=compose.yaml:compose.collector-dotnet.yaml:compose.s3-garage.yaml:compose.engine-starrocks.yaml
```

В `.env` также нужны `VARIANT=1`, `SOURCE=github`, фильтр `PullRequestEvent,IssuesEvent,IssueCommentEvent`, `COLLECTOR_USER_AGENT` с реальным контактом и, начиная с ЛР3, `COLLECTOR_LAKE_PREFIX=raw` и переменные `S3_*`, `CATALOG_*`. Имена секретных переменных уже настроены в стенде. Не выводите значения `.env` в терминал для скриншотов.

Сборщик собирается так:

```bash
docker compose build collector
```

Если нужны данные за фиксированный период, укажите `COLLECTOR_HISTORY_FROM` и `COLLECTOR_HISTORY_TO` в UTC. Без них `backfill` по умолчанию запрашивает семь календарных суток до текущей даты. Не запускайте несколько экземпляров `record` одновременно.

## ЛР1 — сбор исходных данных

### Запуск

Разовый backfill запускается при необходимости:

```bash
docker compose run --rm collector backfill
```

Затем поднимите профиль ЛР1:

```bash
docker compose --profile lab1 up -d
docker compose ps
docker compose logs -f collector
```

Сборщик работает в режиме `record`. Команда `logs -f` только показывает журнал: выйти из просмотра можно `Ctrl+C`; сам контейнер продолжит работу. Для остановки сборщика отдельно используйте `docker compose stop collector`.

### Проверка

В другом окне WSL проверьте, что накапливаются сжатые почасовые файлы:

```bash
find data/raw/history data/raw/stream -type f -name '*.jsonl.gz' | wc -l
find data/raw/history -type f -name '*.jsonl.gz' | wc -l
find data/raw/stream -type f -name '*.jsonl.gz' | wc -l
```

Смотрите сообщения `collector` и, для ЛР3+, `raw-sync`. Час может временно возвращать `404`, если архив GH Archive для этого часа ещё недоступен; сборщик повторяет запрос позднее. Фиксируйте период наблюдения, количество событий, число файлов и размер слоя raw. Для проверки восстановления после перезапуска зафиксируйте курсор и размеры до остановки, перезапустите только `collector` и проверьте, что сбор продолжается без потери завершённых часов.

### Что уже получено

- За час `2026-12-16T23:00:00Z`: `got=16835`, после фильтра — `kept=2461`.
- Было найдено **169** `.jsonl.gz` в `raw/history` и `raw/stream`; пользователь подтвердил совпадение количества файлов и маркеров синхронизации.
- Полный суточный замер скорости и объёма, перезапуск и отдельная проверка лимита `COLLECTOR_RAW_LIMIT_GB` ещё нужны для полной приёмки ЛР1.

## ЛР2 — Avro и Parquet

### Проверка Avro

```bash
docker compose run --rm collector check-schema
```

Версия 2 (`schemas/event.v2.avsc`) добавляет поле `source` с Avro default `gharchive`. Проверяйте число обработанных записей и `errors=0`; двусторонняя проверка должна показать, что v1 читается v2 за счёт default, а v1 игнорирует лишнее поле при чтении v2.

### Конвертация

```bash
docker compose run --rm collector to-parquet
```

Результат складывается в `data/duckdb/parquet/events/event_date=...`. Повторный `to-parquet` очищает и пересоздаёт каталог назначения, поэтому исходное сырьё должно оставаться на месте. Для проверки результата:

```bash
find data/duckdb/parquet/events -type f -name '*.parquet' | wc -l
du -sh data/duckdb/parquet/events
```

### Что уже получено

- Контрольный файл `raw/history/dt=2026-12-16/hour=11/events-2026121611.jsonl.gz`: **3 019** событий, `errors=0`, `reverseChecks=3019`, `jsonBytes=17 924 820`, `avroBytes=17 539 494`.
- Конвертация 169 входных файлов: **462 861** событий, **7** датных партиций, **168** Parquet-файлов, около **905 MB**.
- Повторную конвертацию специально для проверки идемпотентности ещё следует запустить и сравнить итоговые числа.

## ЛР3 — Garage, очистка и отсечение партиций

### Поднять сервисы и проверить синхронизацию

```bash
cd ~/stand
docker compose --profile lab3 up -d
docker compose ps
docker compose logs -f raw-sync
```

Дождитесь статуса Garage `healthy` и завершения копирования. Raw-синхронизация переносит файлы в bucket `lake` под префиксом `raw`; исходники остаются в `data/raw`.

### DuckDB и доступ к Garage

Запустите интерактивный DuckDB:

```bash
docker compose run --rm duckdb
```

В приглашении DuckDB создайте S3 secret со значениями из `.env` (не записывайте сами ключи в заметки):

```sql
LOAD httpfs;
CREATE SECRET s3sec (
  TYPE s3,
  KEY_ID '<значение S3_ACCESS_KEY из .env>',
  SECRET '<значение S3_SECRET_KEY из .env>',
  ENDPOINT 's3:9000',
  REGION 'stand',
  URL_STYLE 'path',
  USE_SSL false
);
SET threads=1;
SET preserve_insertion_order=false;
```

`USE_SSL false` нужно для локального HTTP endpoint Garage. При нехватке памяти оставьте `threads=1` и `preserve_insertion_order=false`.

### Очистка двух дат

SQL `jobs/clean.sql` использует день D и сырьё D+1, чтобы учесть поздние события. Запускайте отдельно для каждой даты:

```sql
SET VARIABLE day = DATE '2026-12-15';
.read /jobs/clean.sql

SET VARIABLE day = DATE '2026-12-14';
.read /jobs/clean.sql
```

Ожидаемые файлы: `s3://lake/clean/events/event_date=2026-12-14/*.parquet` и дата `2026-12-15`.

### Проверка partition pruning

Пример формы запроса для всего очищенного слоя и для одной даты:

```sql
EXPLAIN ANALYZE
SELECT count(*)
FROM read_parquet('s3://lake/clean/events/**/*.parquet', hive_partitioning=true);

EXPLAIN ANALYZE
SELECT count(*)
FROM read_parquet('s3://lake/clean/events/**/*.parquet', hive_partitioning=true)
WHERE event_date = DATE '2026-12-15';
```

В отчёт переносите число строк и файлов, объём чтения, число GET-запросов и время из своего `EXPLAIN ANALYZE`. Одного запуска недостаточно для медианы; помечайте его как единичное измерение.

### Что уже получено

- `jobs/clean.sql` выполнен для 14 и 15 декабря.
- Всего: **116 345** строк. За 15 декабря: **59 005**; за 14 декабря: **57 340**.
- Без фильтра: 2 файла, 116 345 строк, HTTP input **128.7 KiB**, 3 GET, **0.0134 s**.
- С фильтром за 15 декабря: прочитан 1 из 2 файлов, 59 005 строк, HTTP input **797 B**, 1 GET, **0.0063 s**.
- Время — единичные замеры в том запуске, не медиана.

## ЛР4 — Iceberg, StarRocks и Spark

### Поднять профиль и настроить Spark

```bash
cd ~/stand
docker compose --profile lab4 up -d
docker compose ps
```

Файл `conf/spark/spark-defaults.conf` содержит подключение Iceberg REST/Lakekeeper и Garage. Секреты передаются ссылками на `.env`:

```properties
spark.sql.catalog.lake  org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.lake.type  rest
spark.sql.catalog.lake.uri  ${ENV:CATALOG_URI}
spark.sql.catalog.lake.warehouse  ${ENV:CATALOG_WAREHOUSE}
spark.sql.catalog.lake.io-impl  org.apache.iceberg.aws.s3.S3FileIO
spark.sql.catalog.lake.s3.endpoint  ${ENV:S3_ENDPOINT}
spark.sql.catalog.lake.s3.region  ${ENV:S3_REGION}
spark.sql.catalog.lake.s3.access-key-id  ${ENV:S3_ACCESS_KEY}
spark.sql.catalog.lake.s3.secret-access-key  ${ENV:S3_SECRET_KEY}
spark.sql.catalog.lake.s3.path-style-access  true
```

В контейнере запускайте SQL CLI полным путём:

```bash
docker compose run --rm spark /opt/spark/bin/spark-sql
```

У образа `spark-sql` без полного пути не находится в `PATH`. Проверка соединения:

```sql
SHOW NAMESPACES IN lake;
```

Ожидается namespace `clean`.

### Загрузить очищенные даты в Iceberg

В DuckDB с настроенным Iceberg catalog и S3 secret:

```sql
SET VARIABLE day = DATE '2026-12-15';
.read /jobs/iceberg_load.sql

SET VARIABLE day = DATE '2026-12-14';
.read /jobs/iceberg_load.sql
```

Скрипт сначала удаляет выбранную дату, затем загружает её заново, поэтому обычный повтор является идемпотентным. Контроль ошибочного повтора без `DELETE` делайте отдельной командой Spark, описанной ниже.

### Проверка в StarRocks

Создайте внешний каталог один раз в MySQL CLI движка. Значения ключей возьмите локально из `.env`:

```bash
docker compose exec engine mysql -h127.0.0.1 -P9030 -uroot
```

```sql
CREATE EXTERNAL CATALOG lake_ice PROPERTIES (
  "type" = "iceberg",
  "iceberg.catalog.type" = "rest",
  "iceberg.catalog.uri" = "http://catalog:8181/catalog",
  "iceberg.catalog.warehouse" = "lake",
  "aws.s3.endpoint" = "http://s3:9000",
  "aws.s3.region" = "stand",
  "aws.s3.access_key" = '<S3_ACCESS_KEY из .env>',
  "aws.s3.secret_key" = '<S3_SECRET_KEY из .env>',
  "aws.s3.enable_path_style_access" = "true",
  "aws.s3.enable_ssl" = "false"
);
SHOW DATABASES FROM lake_ice;
SHOW TABLES FROM lake_ice.clean;
```

Базовые запросы для сверки:

```sql
SELECT count(*) FROM lake_ice.clean.events;

SELECT count(*)
FROM lake_ice.clean.events
WHERE event_time >= '2026-12-15 00:00:00'
  AND event_time <  '2026-12-16 00:00:00';
```

Ожидаются 116 345 строк за обе даты и 59 005 за 15 декабря. Сохраняйте `EXPLAIN ANALYZE` и профили из своего запуска: число scan ranges, файлов, bytes, строк и время. Фильтр по партиционируемому `event_time` сокращал выбранные файлы с 2 до 1.

### Снимки, контрольный дубль и откат

Список и текущий объём:

```sql
SELECT snapshot_id, parent_id, operation, committed_at
FROM lake.clean.events.snapshots
ORDER BY committed_at;

SELECT count(*) FROM lake.clean.events;
```

Перед ошибочной повторной вставкой сохраните current snapshot ID и проверьте его через time travel:

```sql
SELECT count(*)
FROM lake.clean.events VERSION AS OF <CURRENT_SNAPSHOT_ID>;
```

Пример контролируемого повтора дня без удаления (подставляется нужная дата):

```sql
INSERT INTO lake.clean.events
SELECT event_key, event_time, payload, event_date, source
FROM lake.clean.events
WHERE event_date = DATE '2026-12-15';

SELECT count(*) FROM lake.clean.events;
```

Ожидаемый дубль за 15 декабря увеличивает число строк на 59 005, с 116 345 до 175 350. После фиксации нового append-снимка вернитесь к ID сохранённого снимка до вставки:

```sql
CALL lake.system.rollback_to_snapshot('clean.events', <CURRENT_SNAPSHOT_ID>);
SELECT count(*) FROM lake.clean.events;
```

Ожидается возврат к 116 345 строкам. `rollback_to_snapshot` работает для предка текущего снимка; чтобы указать существующий снимок, который не является предком, используется `set_current_snapshot`.

### Компакция и измерения файлов

Перед и после операции сохраните:

```sql
SELECT count(*) AS file_count,
       sum(file_size_in_bytes) AS total_bytes,
       sum(record_count) AS total_records
FROM lake.clean.events.files;
```

Затем запустите принудительное переписывание файлов:

```sql
CALL lake.system.rewrite_data_files(
  table => 'clean.events',
  options => map('rewrite-all', 'true')
);
```

При малом числе файлов обычный порог может не выбрать файл-группы. Зафиксируйте результат процедуры и повторите запрос по `.files`; отдельно убедитесь, что число строк не изменилось.

### Очистка снимков

Сначала сохраните список `.snapshots`. Выберите cutoff между снимками, которые разрешено удалить и которые хотите оставить; не копируйте дату ниже вслепую, если история у вас другая.

Выполненная на этом стенде команда:

```sql
CALL lake.system.expire_snapshots(
  table => 'clean.events',
  older_than => TIMESTAMP '2026-12-17 01:16:00',
  retain_last => 2
);
```

После операции снова запросите `.snapshots`, `.files` и `count(*)`. Счётчики процедуры показывают удалённые data-файлы, delete-файлы, manifests, manifest lists и статистику. В выполненном запуске удалён один manifest list, data-файлов — ноль; число снимков изменилось с 3 до 2. Общий размер bucket после всех операций был **196 объектов / 1.2 GB**; общий счёт непосредственно перед expire в тот раз отдельно не сняли.

### Эволюция схемы

До изменения схемы запишите `DESCRIBE` и список data-файлов. Добавьте поле `source`, как в Avro v2:

```sql
ALTER TABLE lake.clean.events ADD COLUMN source STRING;

SELECT count(*) AS rows,
       count(source) AS populated_source,
       count(*) - count(source) AS empty_source
FROM lake.clean.events;

SELECT file_path, file_size_in_bytes
FROM lake.clean.events.files
ORDER BY file_path;
```

Если `source` уже есть в схеме, повторно `ADD COLUMN` не выполняйте. Новое поле старых Parquet-записей читается как `NULL`; Avro default `gharchive` автоматически не заполняет ранее записанные Parquet-файлы. Сверьте пути/размеры с результатом до `ALTER TABLE`: они должны остаться прежними.

### Фактические результаты ЛР4 на стенде

- DuckDB и StarRocks сверили 59 005 строк за 15 декабря и 116 345 за обе даты.
- StarRocks холодный filtered-запрос по `event_date` занял 3 min 0.71 s; прогретые запросы: общий count — 0.10 s, фильтр `event_time` — 0.11 s. Время зависит от прогрева.
- Профиль StarRocks без фильтра: **2 файла / 233 889 287 B**, 2 scan ranges, 66 ms; count использовал file metrics.
- Профиль по `event_time` за сутки: **1 файл / 120 740 009 B**, 1 scan range, 64 ms, 59 005 строк; отбор сократил размер выбранных файлов примерно на 48.4%.
- В Iceberg до компакции: 2 файла / 233 889 287 B / 116 345 строк. После: 2 файла / 148 730 336 B / 116 345 строк; уменьшение размера **85 158 951 B (~36.4%)**.
- Снимки проверены; ошибочный повтор даты поднял count до 175 350, rollback вернул 116 345.
- `expire_snapshots`: снимков 3 → 2, удалён 1 manifest list, data-файлы не удалялись.
- После `ADD COLUMN source`: `rows=116345`, `populated_source=0`, `empty_source=116345`; пути и размеры data-файлов не изменились.
- Текущий журнал и каталог данных обновлены в `NOTES.md` и `CATALOG.md`.

## Что проверить перед сдачей

1. ЛР1: снять полный суточный объём и скорость, проверить восстановление после перезапуска и лимит raw.
2. ЛР2: повторить `to-parquet` и сравнить число строк, партиций и файлов; сохранить скрин или вывод проверки.
3. ЛР3: убедиться, что все нужные raw-файлы синхронизированы; приложить `EXPLAIN ANALYZE` с и без фильтра даты.
4. ЛР4: приложить запросы StarRocks и профили, snapshot history до/после, `.files` до/после compaction, результат expire и schema evolution.
5. Для точного общего числа объектов Garage непосредственно до и после expire понадобится повторный контроль на будущей тренировочной таблице/прогоне: на текущем запуске после expire зафиксирован только счётчик удалённых объектов процедуры.

## Остановка стенда

Чтобы остановить сервисы, но оставить данные:

```bash
cd ~/stand
docker compose down
```

Чтобы снова продолжить конкретную работу, поднимите её профиль, например `docker compose --profile lab4 up -d`. Для выхода из просмотра логов используйте `Ctrl+C`; это не останавливает контейнер.
