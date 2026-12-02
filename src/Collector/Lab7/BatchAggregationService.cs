using System.Text.Json;
using Parquet.Serialization;
using Collector.Configuration;
using Collector.Infrastructure;

namespace Collector.Lab7;

public sealed class BatchAggregationService(JsonLogger logger)
{
    public async Task RunAsync(string day, CancellationToken token)
    {
        if (!DateTime.TryParse(day, out var parsed)) throw new ArgumentException("Дата должна быть в формате YYYY-MM-DD.");
        var input = Path.Combine("data", "lake", "clean", "events", $"event_date={parsed:yyyy-MM-dd}");
        var files = Directory.Exists(input) ? Directory.EnumerateFiles(input, "*.parquet").ToArray() : [];
        if (files.Length == 0) throw new FileNotFoundException($"Не найдена очищенная партиция: {input}");

        var groups = new Dictionary<GroupKey, HashSet<string>>();
        foreach (var file in files)
        {
            var rows = await ParquetSerializer.DeserializeAsync<CleanEvent>(file, new ParquetSerializerOptions(), token);
            foreach (var row in rows)
            {
                using var json = JsonDocument.Parse(row.payload);
                var root = json.RootElement;
                var type = root.TryGetProperty("type", out var typeNode) ? typeNode.GetString() ?? "unknown" : "unknown";
                var repository = "unknown";
                if (root.TryGetProperty("repo", out var repo) && repo.TryGetProperty("name", out var name)) repository = name.GetString() ?? "unknown";
                var key = new GroupKey(row.event_time.UtcDateTime.Date.AddHours(row.event_time.UtcDateTime.Hour), type, repository);
                if (!groups.TryGetValue(key, out var keys)) groups[key] = keys = [];
                keys.Add(row.event_key);
            }
        }

        var output = groups.Select(x => new HourlyAggregate(parsed.Date, x.Key.event_hour, x.Key.event_type, x.Key.repository, x.Value.Count)).OrderBy(x => x.event_hour).ToList();
        var outputRoot = Path.Combine("data", "lake", "clean", "events_hourly", $"event_date={parsed:yyyy-MM-dd}");
        Directory.CreateDirectory(outputRoot);
        await ParquetSerializer.SerializeAsync(output, Path.Combine(outputRoot, "events.parquet"), new ParquetSerializerOptions(), token);
        await logger.InfoAsync("csharp_batch_aggregate_completed", new { day, inputFiles = files.Length, groups = output.Count, outputRoot });
    }

    public sealed class CleanEvent
    {
        public string event_key { get; set; } = "";
        public DateTimeOffset event_time { get; set; }
        public string payload { get; set; } = "";
        public DateTime event_date { get; set; }
    }
    private sealed record GroupKey(DateTime event_hour, string event_type, string repository);
    private sealed record HourlyAggregate(DateTime event_date, DateTime event_hour, string event_type, string repository, long unique_events)
    {
        public long events => unique_events;
    }
}
