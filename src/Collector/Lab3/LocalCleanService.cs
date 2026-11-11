using System.IO.Compression;
using System.Text.Json;
using Parquet.Serialization;
using Collector.Configuration;
using Collector.Infrastructure;

namespace Collector.Lab3;

/// <summary>Локальный эквивалент шага ЛР3 для проверки без Garage/DuckDB.</summary>
public sealed class LocalCleanService(CollectorOptions options, JsonLogger logger)
{
    public async Task RunAsync(CancellationToken token)
    {
        if (!Directory.Exists(options.RawDirectory))
            throw new DirectoryNotFoundException($"Слой сырья не найден: {Path.GetFullPath(options.RawDirectory)}");

        var latest = new Dictionary<string, CleanEvent>(StringComparer.Ordinal);
        foreach (var file in Directory.EnumerateFiles(options.RawDirectory, "*.jsonl.gz", SearchOption.AllDirectories))
        {
            await using var input = File.OpenRead(file);
            await using var gzip = new GZipStream(input, CompressionMode.Decompress);
            using var reader = new StreamReader(gzip);
            string? line;
            while ((line = await reader.ReadLineAsync(token)) is not null)
            {
                if (string.IsNullOrWhiteSpace(line)) continue;
                using var doc = JsonDocument.Parse(line);
                var root = doc.RootElement;
                if (!root.TryGetProperty("event_key", out var keyNode) || !root.TryGetProperty("event_time", out var timeNode)) continue;
                if (!DateTimeOffset.TryParse(timeNode.GetString(), out var eventTime)) continue;
                var key = keyNode.GetString();
                if (string.IsNullOrWhiteSpace(key)) continue;
                var item = new CleanEvent(key, eventTime.ToUniversalTime(), root.GetProperty("payload").GetRawText(), eventTime.UtcDateTime.Date);
                if (!latest.TryGetValue(key, out var old) || item.event_time > old.event_time) latest[key] = item;
            }
        }

        var outputRoot = Path.Combine(options.RawDirectory, "..", "lake", "clean", "events");
        outputRoot = Path.GetFullPath(outputRoot);
        Directory.CreateDirectory(outputRoot);
        foreach (var group in latest.Values.GroupBy(e => e.event_date).OrderBy(g => g.Key))
        {
            var directory = Path.Combine(outputRoot, $"event_date={group.Key:yyyy-MM-dd}");
            Directory.CreateDirectory(directory);
            var target = Path.Combine(directory, "events.parquet");
            await ParquetSerializer.SerializeAsync(group.ToList(), target, new ParquetSerializerOptions(), token);
        }

        await logger.InfoAsync("local_clean_completed", new { inputFiles = Directory.EnumerateFiles(options.RawDirectory, "*.jsonl.gz", SearchOption.AllDirectories).Count(), uniqueEvents = latest.Count, outputRoot });
    }

    private sealed record CleanEvent(string event_key, DateTimeOffset event_time, string payload, DateTime event_date);
}
