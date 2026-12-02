# Проверка ЛР6–ЛР9

## ЛР6

1. Поднимите Kafka и Schema Registry профилем `lab6`.
2. Создайте тему:

   ```powershell
   .\jobs\kafka_setup.ps1 -Topic github-events -Partitions 3
   ```

3. Зарегистрируйте v2 и проверьте несовместимую схему:

   ```powershell
   python jobs/register_schema.py --topic github-events
   ```

   Ожидается успешная регистрация v2, `is_compatible=false` и HTTP 409 для `event.incompatible.avsc`.

4. Задайте `BROKER_BOOTSTRAP`, `REGISTRY_URL`, `COLLECTOR_TOPIC=github-events` и запустите:

   ```powershell
   dotnet run --project src/Collector/Collector.csproj -- produce
   ```

   Файлы `raw.stream` должны продолжать появляться даже при временно недоступном Kafka.

5. Для повтора часа задайте `COLLECTOR_HISTORY_FROM`, `COLLECTOR_HISTORY_TO`, `COLLECTOR_REPLAY_TOPIC` и запустите `replay`.
6. Запустите C# sink:

   ```powershell
   dotnet run --project src/Collector/Collector.csproj -- sink
   ```

   Он использует группу `sink`, фиксирует offset после записи Parquet и пишет `raw/topic/dt=.../hour=...`.
7. Сравните ключи `raw.topic` и `raw.stream` запросом DuckDB. Остановите sink, покажите рост lag, затем запустите снова и дождитесь нулевого lag.

## ЛР7

```powershell
dotnet run --project src/Collector/Collector.csproj -- aggregate-csharp 2024-01-15
dotnet run --project src/Collector/Collector.csproj -- quality-csharp 2024-01-15
```

Проверьте `data/lake/clean/events_hourly/event_date=2024-01-15`. Для нескольких суток используйте `pipeline-csharp`:

```powershell
dotnet run --project src/Collector/Collector.csproj -- pipeline-csharp 2024-01-15 2024-01-16 2024-01-17
```

Для записи результата в Iceberg используйте `jobs/iceberg_load.sql`; C# выполняет локальный эквивалент агрегирования. Dagster/Python-пайплайн — совместимый профиль стенда; расписание — 01:30 UTC.

## ЛР8

1. Измерьте `received_at - event_time` и внесите median/p95/p99 в `NOTES.md`.
2. Запустите:

   ```text
   dotnet run --project src/Collector/Collector.csproj -- stream-csharp
   ```

3. Проверьте `lake.clean.events_rt`, view `mart.events_rt` и панель Superset.
4. Отправьте событие старше watermark, зафиксируйте, что оно не попало в append-результат после закрытия окна.
5. Сравните поток с ЛР7 по часам и измерению. Для перезапуска удалите контейнер задания, но сохраните `/home/spark/state`, затем запустите его снова и проверьте отсутствие дублей.

## ЛР9

Выполните вопрос из `jobs/research.sql` тремя путями: DuckDB, StarRocks и ClickHouse. C# может подготовить локальный Parquet-агрегат, но запросы к Iceberg и ClickHouse остаются SQL. Для каждого сделайте три запуска, запишите медиану времени и объём чтения. Результат оформите в Superset и опишите одно расширение платформы в `CATALOG.md`.
