using System.Text.Json;
using Parquet.Serialization;
using Collector.Configuration;
using Collector.Infrastructure;
using Collector.Lab6;

namespace Collector.Lab8;

public sealed class StreamingAggregationService(Collector.Configuration.CollectorOptions options)
{
    private static readonly TimeSpan Window = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan Watermark = TimeSpan.FromMinutes(15);

    public async Task RunAsync(CancellationToken token)
    {
        var checkpointPath = Environment.GetEnvironmentVariable("STREAM_CHECKPOINT") ?? Path.Combine("data", "stream", "state.json");
        var state = await LoadAsync(checkpointPath, token);
        using var consumer = new KafkaAvroConsumer(options, "stream-csharp");
        consumer.Subscribe(options.Topic);
        try
        {
            while (!token.IsCancellationRequested)
            {
                var result = consumer.Poll(TimeSpan.FromSeconds(1));
                if (result is null) continue;
                var (item, message) = result.Value;
                if (state.MaxEventTime is null || item.EventTime > state.MaxEventTime) state.MaxEventTime = item.EventTime;
                var start = Floor(item.EventTime.UtcDateTime, Window);
                var key = $"{start:O}|{GetDimension(item.Payload, "type", "unknown")}|{GetRepository(item.Payload)}";
                if (!state.Windows.TryGetValue(key, out var window))
                {
                    window = new PendingWindow(start, start + Window, GetDimension(item.Payload, "type", "unknown"), GetRepository(item.Payload), []);
                    state.Windows[key] = window;
                }
                window.Keys.Add(item.EventKey);
                await FlushClosedAsync(state, token);
                await SaveAsync(checkpointPath, state, token);
                consumer.Commit(message);
            }
        }
        finally
        {
            await SaveAsync(checkpointPath, state, CancellationToken.None);
        }
    }

    private static async Task FlushClosedAsync(StreamState state, CancellationToken token)
    {
        if (state.MaxEventTime is null) return;
        var watermark = state.MaxEventTime.Value - Watermark;
        var closed = state.Windows.Where(x => x.Value.End <= watermark).ToArray();
        foreach (var entry in closed)
        {
            var row = entry.Value;
            var root = Path.Combine("data", "lake", "clean", "events_rt", $"event_date={row.Start:yyyy-MM-dd}");
            Directory.CreateDirectory(root);
            var file = Path.Combine(root, $"window-{row.Start:yyyyMMddHHmm}-{Guid.NewGuid():N}.parquet");
            await ParquetSerializer.SerializeAsync([new RealtimeAggregate(row.Start, row.End, row.EventType, row.Repository, row.Keys.Count)], file, new ParquetSerializerOptions(), token);
            state.Windows.Remove(entry.Key);
        }
    }

    private static DateTime Floor(DateTime value, TimeSpan size) => new(value.Ticks - value.Ticks % size.Ticks, DateTimeKind.Utc);
    private static string GetDimension(string payload, string name, string fallback)
    {
        using var document = JsonDocument.Parse(payload);
        return document.RootElement.TryGetProperty(name, out var value) ? value.GetString() ?? fallback : fallback;
    }
    private static string GetRepository(string payload)
    {
        using var document = JsonDocument.Parse(payload);
        return document.RootElement.TryGetProperty("repo", out var repo) && repo.TryGetProperty("name", out var name) ? name.GetString() ?? "unknown" : "unknown";
    }
    private static async Task<StreamState> LoadAsync(string path, CancellationToken token)
    {
        if (!File.Exists(path)) return new StreamState();
        await using var input = File.OpenRead(path);
        return await JsonSerializer.DeserializeAsync<StreamState>(input, cancellationToken: token) ?? new StreamState();
    }
    private static async Task SaveAsync(string path, StreamState state, CancellationToken token)
    {
        Directory.CreateDirectory(Path.GetDirectoryName(Path.GetFullPath(path))!);
        await using var output = File.Create(path);
        await JsonSerializer.SerializeAsync(output, state, cancellationToken: token);
    }

    private sealed class StreamState
    {
        public DateTimeOffset? MaxEventTime { get; set; }
        public Dictionary<string, PendingWindow> Windows { get; set; } = [];
    }
    private sealed class PendingWindow(DateTime start, DateTime end, string eventType, string repository, HashSet<string> keys)
    {
        public DateTime Start { get; set; } = start;
        public DateTime End { get; set; } = end;
        public string EventType { get; set; } = eventType;
        public string Repository { get; set; } = repository;
        public HashSet<string> Keys { get; set; } = keys;
    }
    private sealed record RealtimeAggregate(DateTime window_start, DateTime window_end, string event_type, string repository, long unique_events);
}
