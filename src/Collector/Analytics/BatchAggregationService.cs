using Collector.Configuration;
using Collector.Infrastructure;
using Collector.Domain;

namespace Collector.Analytics;

public sealed class BatchAggregationService(CollectorOptions options, JsonLogger logger)
{
    public async Task RunAsync(EventDay day, CancellationToken token)
    {
        var normalizedDay = day.ToString();
        var cleanStore = new CleanEventParquetStore(options.Storage.LakeDirectory);
        var input = cleanStore.GetPartitionDirectory(day);
        var files = cleanStore.GetPartitionFiles(day);
        if (files.Length == 0) throw new FileNotFoundException($"Не найдена очищенная партиция: {input}");

        var groups = new Dictionary<GroupKey, long>();
        foreach (var file in files)
        {
            var rows = await cleanStore.ReadFileAsync(file, token);
            foreach (var row in rows)
            {
                var (eventType, repository) = RawEventJson.ParseDimensions(row.payload);
                var key = new GroupKey(row.event_time.UtcDateTime.Date.AddHours(row.event_time.UtcDateTime.Hour), eventType, repository);
                groups.TryGetValue(key, out var count);
                groups[key] = count + 1;
            }
        }

        var eventDate = day.AtMidnight();
        var output = groups.Select(x => new HourlyAggregate(eventDate, x.Key.event_hour, x.Key.event_type, x.Key.repository, x.Value)).OrderBy(x => x.event_hour).ToList();
        var outputRoot = Path.Combine(options.Storage.LakeDirectory, "clean", "events_hourly", $"event_date={normalizedDay}");
        Directory.CreateDirectory(outputRoot);
        await AtomicParquetWriter.WriteAsync(output, Path.Combine(outputRoot, "events.parquet"), token);
        await logger.InfoAsync("csharp_batch_aggregate_completed", new { day = normalizedDay, inputFiles = files.Length, groups = output.Count, outputRoot });
    }

    private sealed record GroupKey(DateTime event_hour, string event_type, string repository);
    private sealed record HourlyAggregate(DateTime event_date, DateTime event_hour, string event_type, string repository, long unique_events)
    {
        public long events => unique_events;
    }
}
