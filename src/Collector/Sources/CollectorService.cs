using System.IO.Compression;
using System.Text.Json;
using Collector.Configuration;
using Collector.Domain;
using Collector.Infrastructure;
using Collector.Storage;

namespace Collector.Sources;

public sealed class CollectorService(CollectorOptions options, JsonLogger logger)
{
    public async Task RunAsync(string mode, CancellationToken token)
    {
        using var httpClient = new HttpClient { Timeout = TimeSpan.FromMinutes(10) };
        httpClient.DefaultRequestHeaders.UserAgent.ParseAdd(options.UserAgent);

        var metrics = new MetricsServer(options.MetricsPort, mode);
        using var metricsCts = CancellationTokenSource.CreateLinkedTokenSource(token);
        _ = metrics.RunAsync(metricsCts.Token);

        var http = new RetryingHttpClient(httpClient, logger, options.MaxRetries, options.MaxBackoffSeconds);
        var source = new GhArchiveSource(options, http, logger, metrics);
        var store = new RawEventStore(options, metrics);
        await using var publisher = mode.Equals("produce", StringComparison.OrdinalIgnoreCase)
            ? new KafkaAvroPublisher(options, Path.Combine(options.SchemaDirectory, "event.v2.avsc"))
            : null;

        await logger.InfoAsync("collector_started", new { mode });

        if (mode.Equals("backfill", StringComparison.OrdinalIgnoreCase))
        {
            var from = options.HistoryFrom ?? DateTime.UtcNow.AddDays(-7).Date;
            var to = options.HistoryTo ?? DateTime.UtcNow.Date;
            for (var hour = from; hour < to; hour = hour.AddHours(1))
                await ProcessWithRetryAsync(hour, "history", source, store, metrics, publisher, options.Topic, token);
        }
        else
        {
            var cursor = new CursorStore(options.RawDirectory);
            var now = DateTime.UtcNow;
            var next = await cursor.ReadAsync(token)
                ?? new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Utc).AddHours(-1);
            while (!token.IsCancellationRequested)
            {
                var closed = DateTime.UtcNow.AddHours(-1).AddMinutes(-options.PublicationDelayMinutes);
                if (next <= closed)
                {
                    await ProcessWithRetryAsync(next, "stream", source, store, metrics, publisher, options.Topic, token);
                    await cursor.WriteAsync(next, token);
                    next = next.AddHours(1);
                }
                else await Task.Delay(TimeSpan.FromSeconds(options.PollSeconds), token);
            }
        }
        metricsCts.Cancel();
    }

    public async Task ReplayAsync(CancellationToken token)
    {
        await using var publisher = new KafkaAvroPublisher(options, Path.Combine(options.SchemaDirectory, "event.v2.avsc"));
        var from = options.HistoryFrom ?? DateTime.UtcNow.Date.AddDays(-1);
        var to = options.HistoryTo ?? from.AddHours(1);
        var files = Directory.EnumerateFiles(options.RawDirectory, "*.jsonl.gz", SearchOption.AllDirectories)
            .OrderBy(path => path);
        foreach (var file in files)
        {
            await using var input = File.OpenRead(file);
            await using var gzip = new GZipStream(input, CompressionMode.Decompress);
            using var reader = new StreamReader(gzip);
            string? line;
            while ((line = await reader.ReadLineAsync(token)) is not null)
            {
                using var document = JsonDocument.Parse(line);
                var root = document.RootElement;
                var time = DateTimeOffset.Parse(root.GetProperty("event_time").GetString()!);
                if (time < from || time >= to) continue;
                var item = new RawEvent(root.GetProperty("event_key").GetString()!, time,
                    root.GetProperty("payload").GetRawText());
                try { await publisher.PublishAsync(item, options.ReplayTopic, token); }
                catch (Exception ex) { await logger.WarningAsync("replay_publish_failed", new { error = ex.Message }); }
                await Task.Delay(TimeSpan.FromMilliseconds(Math.Max(1, 1000 / Math.Max(0.01, options.ReplaySpeed))), token);
            }
        }
    }

    private async Task ProcessWithRetryAsync(
        DateTime hour, string partition, GhArchiveSource source, RawEventStore store,
        MetricsServer metrics, KafkaAvroPublisher? publisher, string topic, CancellationToken token)
    {
        while (true)
        {
            try
            {
                await store.WriteHourAsync(hour, partition, source.ReadHourAsync(hour, token), token);
                if (publisher is not null)
                    await PublishHourAsync(hour, partition, publisher, topic, metrics, token);
                await logger.InfoAsync("closed", new { hour, partition });
                return;
            }
            catch (Exception ex) when (ex is HttpRequestException or InvalidDataException or EndOfStreamException or TaskCanceledException)
            {
                metrics.Errors++;
                await logger.WarningAsync("hour_retry", new { hour, error = ex.Message, delaySeconds = options.PollSeconds });
                await Task.Delay(TimeSpan.FromSeconds(options.PollSeconds), token);
            }
        }
    }

    private async Task PublishHourAsync(
        DateTime hour, string partition, KafkaAvroPublisher publisher, string topic,
        MetricsServer metrics, CancellationToken token)
    {
        var path = Path.Combine(options.RawDirectory, partition, $"dt={hour:yyyy-MM-dd}",
            $"hour={hour:HH}", $"events-{hour:yyyyMMddHH}.jsonl.gz");
        await using var input = File.OpenRead(path);
        await using var gzip = new GZipStream(input, CompressionMode.Decompress);
        using var reader = new StreamReader(gzip);

        while (await reader.ReadLineAsync(token) is { } line)
        {
            using var document = JsonDocument.Parse(line);
            var root = document.RootElement;
            var item = new RawEvent(
                root.GetProperty("event_key").GetString()!,
                DateTimeOffset.Parse(root.GetProperty("event_time").GetString()!),
                root.GetProperty("payload").GetRawText());
            try
            {
                await publisher.PublishAsync(item, topic, token);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                metrics.Errors++;
                await logger.WarningAsync("kafka_publish_failed", new
                {
                    hour,
                    error = ex.Message,
                    action = "replay this hour after recovery"
                });
                break;
            }
        }
    }

}

file sealed class CursorStore(string rawDirectory)
{
    private string Path => System.IO.Path.Combine(rawDirectory, "state", "cursor.txt");

    public async Task<DateTime?> ReadAsync(CancellationToken token)
    {
        var path = File.Exists(Path) ? Path : System.IO.Path.Combine(rawDirectory, "stream", "cursor.txt");
        if (!File.Exists(path)) return null;

        var text = await File.ReadAllTextAsync(path, token);
        return DateTime.TryParse(text, out var date) ? date.ToUniversalTime().AddHours(1) : null;
    }

    public Task WriteAsync(DateTime value, CancellationToken token)
    {
        Directory.CreateDirectory(System.IO.Path.GetDirectoryName(Path)!);
        return WriteAtomicallyAsync(value, token);
    }

    private async Task WriteAtomicallyAsync(DateTime value, CancellationToken token)
    {
        var temporary = Path + ".tmp";
        await File.WriteAllTextAsync(temporary, value.ToString("O"), token);
        File.Move(temporary, Path, true);
    }
}
