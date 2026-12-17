using Collector.Configuration;
using Collector.Infrastructure;
using Collector.Domain;

namespace Collector.Analytics;

public sealed class QualityService(CollectorOptions options, JsonLogger logger)
{
    public async Task RunAsync(EventDay day, CancellationToken token)
    {
        var cleanStore = new CleanEventParquetStore(options.Storage.LakeDirectory);
        var normalizedDay = day.ToString();
        var files = cleanStore.GetPartitionFiles(day);
        var count = 0;
        DateTimeOffset? last = null;
        foreach (var file in files)
        {
            var rows = await cleanStore.ReadFileAsync(file, token);
            foreach (var row in rows)
            {
                if (string.IsNullOrWhiteSpace(row.event_key) || row.event_time == default) throw new InvalidDataException("quality failed: обязательное поле пусто");
                if (row.event_time.UtcDateTime.Date != day.AtMidnight().Date) throw new InvalidDataException("quality failed: event_time вне диапазона суток");
                if (last is null || row.event_time > last) last = row.event_time;
                count++;
            }
        }
        if (count == 0 || last is null) throw new InvalidDataException("quality failed: нет событий или нарушена freshness");
        await logger.InfoAsync("csharp_quality_passed", new { day = normalizedDay, count, lastEvent = last });
    }
}
