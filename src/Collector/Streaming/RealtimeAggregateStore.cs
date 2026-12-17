using Collector.Infrastructure;

namespace Collector.Streaming;

internal sealed class RealtimeAggregateStore(string lakeDirectory)
{
    public async Task WriteAsync(PendingWindow window, CancellationToken token)
    {
        var root = Path.Combine(lakeDirectory, "clean", "events_rt", $"event_date={window.Start:yyyy-MM-dd}");
        Directory.CreateDirectory(root);
        var file = Path.Combine(root, $"window-{window.Start:yyyyMMddHHmm}-{Guid.NewGuid():N}.parquet");
        var row = new RealtimeAggregate(window.Start, window.End, window.EventType, window.Repository, window.Keys.Count);
        await AtomicParquetWriter.WriteAsync(new[] { row }, file, token);
    }

    private sealed record RealtimeAggregate(DateTime window_start, DateTime window_end, string event_type, string repository, long unique_events);
}
