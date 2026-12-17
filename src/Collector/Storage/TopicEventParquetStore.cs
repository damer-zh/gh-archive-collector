using Collector.Infrastructure;

namespace Collector.Storage;

internal sealed class TopicEventParquetStore(string lakeDirectory)
{
    public async Task<int> WriteBatchAsync(IReadOnlyCollection<TopicParquetEvent> events, CancellationToken token)
    {
        if (events.Count == 0) return 0;

        var groups = events.GroupBy(entry => (
            Day: entry.event_time.UtcDateTime.Date,
            Hour: entry.event_time.UtcDateTime.Hour));
        var groupCount = 0;
        foreach (var group in groups)
        {
            token.ThrowIfCancellationRequested();
            var root = Path.Combine(lakeDirectory, "raw", "topic", $"dt={group.Key.Day:yyyy-MM-dd}", $"hour={group.Key.Hour:00}");
            Directory.CreateDirectory(root);
            var path = Path.Combine(root, $"events-{group.Key.Day:yyyyMMdd}{group.Key.Hour:00}-{Guid.NewGuid():N}.parquet");
            await AtomicParquetWriter.WriteAsync(group, path, token);
            groupCount++;
        }

        return groupCount;
    }
}

internal sealed record TopicParquetEvent(string event_key, DateTimeOffset event_time, string payload);
