using System.Text.Json;
using Parquet.Serialization;
using Collector.Configuration;
using Collector.Infrastructure;

namespace Collector.Lab6;

public sealed class KafkaSinkService(CollectorOptions options, JsonLogger logger)
{
    public async Task RunAsync(CancellationToken token)
    {
        using var consumer = new KafkaAvroConsumer(options, "sink");
        consumer.Subscribe(options.Topic);
        var pending = new Dictionary<(DateTime Day, int Hour), List<TopicParquetEvent>>();
        while (!token.IsCancellationRequested)
        {
            var result = consumer.Poll(TimeSpan.FromSeconds(1));
            if (result is null) continue;
            var (item, message) = result.Value;
            var key = (item.EventTime.UtcDateTime.Date, item.EventTime.UtcDateTime.Hour);
            if (!pending.TryGetValue(key, out var rows)) pending[key] = rows = [];
            rows.Add(new TopicParquetEvent(item.EventKey, item.EventTime, item.Payload));
            if (rows.Count >= 1000)
            {
                await FlushAsync(rows, key, token);
                consumer.Commit(message);
                pending.Remove(key);
            }
        }
        foreach (var entry in pending) await FlushAsync(entry.Value, entry.Key, token);
        await logger.InfoAsync("kafka_sink_stopped", new { pendingGroups = pending.Count });
    }

    private static async Task FlushAsync(List<TopicParquetEvent> rows, (DateTime Day, int Hour) key, CancellationToken token)
    {
        if (rows.Count == 0) return;
        var root = Path.Combine("data", "lake", "raw", "topic", $"dt={key.Day:yyyy-MM-dd}", $"hour={key.Hour:00}");
        Directory.CreateDirectory(root);
        var path = Path.Combine(root, $"events-{key.Day:yyyyMMdd}{key.Hour:00}-{Guid.NewGuid():N}.parquet");
        await ParquetSerializer.SerializeAsync(rows, path, new ParquetSerializerOptions(), token);
    }

    private sealed record TopicParquetEvent(string event_key, DateTimeOffset event_time, string payload);
}
