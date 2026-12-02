# Hybrid Systems — вариант 001

Работа выполняется на .NET 9 и C#. Краткие конспекты лабораторных работ находятся в [`docs/labs/`](docs/labs/).

ЛР1–ЛР2 реализуют сборщик GH Archive, Avro-проверку и конвертацию событий в Parquet. Добавлены стендовые артефакты ЛР3–ЛР5: очистка/retention озера, загрузка Iceberg и обслуживание снимков, а также загрузка ClickHouse-витрины.

## ЛР1: запуск локально

```powershell
$env:SOURCE_FILTER = "PullRequestEvent,IssuesEvent,IssueCommentEvent"
$env:COLLECTOR_RAW_DIR = "data/raw"
$env:COLLECTOR_USER_AGENT = "hybrid-systems-collector/1.0 (contact: replace-me)"
dotnet run --project src/Collector/Collector.csproj -- backfill
dotnet run --project src/Collector/Collector.csproj -- record
```

Для исторического среза задаются `COLLECTOR_HISTORY_FROM` и `COLLECTOR_HISTORY_TO` в UTC. Потоковые файлы записываются в `data/raw/stream`, исторические — в `data/raw/history`.

## ЛР2: команды

```powershell
dotnet run --project src/Collector/Collector.csproj -- check-schema
dotnet run --project src/Collector/Collector.csproj -- to-parquet
dotnet run --project src/Collector/Collector.csproj -- clean-local
```

Проверка схемы берёт первый доступный `.jsonl.gz`, а конвертация обрабатывает поток и историю из `COLLECTOR_RAW_DIR`. Команда `clean-local` — локальная C#-проверка очистки ЛР3: дедупликация по `event_key` и запись `data/lake/clean/events/event_date=...`.

## ЛР3–ЛР5

Скрипты находятся в [`jobs/`](jobs/). SQL-файлы используют плейсхолдеры `TARGET_DAY`, `PERIOD_START`, `PERIOD_END`, `S3_ENDPOINT` и учётные данные стенда; перед запуском их подставляет оболочка стенда. Локально retention можно проверить на `data/lake` в режиме `--dry-run`.

## ЛР6–ЛР9

Для ЛР6 используются `produce`, `replay` и C#-команда `sink`. Для ЛР7–ЛР8 основной локальный путь — C#-команды `aggregate-csharp`, `quality-csharp`, `stream-csharp`. Python-файлы в `jobs/` оставлены как совместимые адаптеры для стандартного Spark/Dagster-профиля стенда. ЛР9 содержит пример вопроса и запроса в `jobs/research.sql`.

Полный локальный C#-конвейер ЛР7 запускается так: `dotnet run --project src/Collector/Collector.csproj -- pipeline-csharp 2024-01-15 2024-01-16 2024-01-17`.
