# Проверка ЛР3–ЛР5

SQL-файлы из `jobs/` рассчитаны на стенд курса. C#-команда `clean-local` нужна только для локальной проверки очистки ЛР3; она не заменяет Garage, Iceberg, StarRocks и ClickHouse.

## ЛР3

1. Убедитесь, что в `data/raw/history` и `data/raw/stream` есть `.jsonl.gz`.
2. Выполните локальный эквивалент очистки:

   ```powershell
   dotnet run --project src/Collector/Collector.csproj -- clean-local
   ```

3. Проверьте, что появились каталоги `data/lake/clean/events/event_date=YYYY-MM-DD` и Parquet-файлы.
4. Проверьте повторный запуск: количество файлов и строк не должно удваиваться. C#-команда дедуплицирует по `event_key`.
5. Проверьте retention без удаления:

   ```powershell
   python jobs/retention.py --root data/lake/clean/events --days 2 --dry-run
   ```

6. На стенде Garage выполните `jobs/clean.sql` для суток D, предварительно заменив `TARGET_DAY`. Затем выполните запросы DuckDB к `read_parquet` с предикатом `event_date=D` и без него; в `EXPLAIN ANALYZE` должно быть меньше прочитанных файлов при предикате.

## ЛР4

1. Поднимите профиль с Lakekeeper, StarRocks и Spark.
2. В `jobs/iceberg_load.sql` замените `PERIOD_START` и `PERIOD_END`, создайте `lake.clean.events` и загрузите историю.
3. В StarRocks выполните один запрос без фильтра по `event_time` и один за сутки. Сохраните в `NOTES.md` число файлов, байт и строк из профиля.
4. Повторите одни сутки без удаления как контрольную ошибку. Снимок до ошибки проверьте через `VERSION AS OF`, затем выполните `jobs/maintenance.sql` с `rollback_to_snapshot`.
5. Зафиксируйте число файлов до/после `rewrite_data_files`, затем число снимков и объектов до/после `expire_snapshots`.
6. Добавьте поле `source` из `schemas/event.v2.avsc` и убедитесь, что список data-файлов не изменился, а старые строки имеют пустое/значение по умолчанию поле.

## ЛР5

1. Поднимите ClickHouse и Superset.
2. В `jobs/stg_load.sql` замените `TARGET_DAY`, `S3_ENDPOINT` и учётные данные. Загрузите несколько суток в `stg.events`.
3. Повторите загрузку одних суток и сравните `count()` до/после: число строк не должно увеличиться.
4. Выполните `jobs/mart_load.sql`. Проверьте наличие `core.events`, `mart.fact_events`, `mart.dim_repository` и materialized view `mart.events_hourly_mv`.
5. Для SCD2 проверьте один `repository_id` на две даты: значение атрибута выбирается условием `valid_from <= event_time AND event_time < valid_to`.
6. В Superset создайте три панели: динамика по часам, распределение по типу события и топ репозиториев. В `NOTES.md` запишите вопрос, тип графика и обоснование.
7. Один вопрос выполните тремя путями: DuckDB по Parquet, StarRocks по `lake.clean.events`, ClickHouse по `mart`. Для каждого пути сохраните медиану трёх запусков и объём чтения.

Если сервисы стенда не запущены, можно выполнить только локальную часть ЛР3; пункты ЛР4–ЛР5 требуют соответствующих сервисов.
