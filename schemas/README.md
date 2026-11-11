# Схемы ЛР2

- `event.v1.avsc` и `event.avsc` — версия 1: обязательные `event_key`, `event_time`, `payload`.
- `event.v2.avsc` — версия 2: добавлено поле `source` со значением по умолчанию `gharchive`.

Проверка выполняется из C# командой `dotnet run --project src/Collector/Collector.csproj -- check-schema`.
