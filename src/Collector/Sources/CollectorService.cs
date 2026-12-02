using Collector.Configuration;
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
        
        Console.WriteLine($"Collector started in {mode} mode. Base URL: {options.BaseUrl}, Raw Directory: {options.RawDirectory}, Parquet Directory: {options.ParquetDirectory}, Schema Directory: {options.SchemaDirectory}, Event Types: {string.Join(", ", options.EventTypes)}, Poll Seconds: {options.PollSeconds}, Publication Delay Minutes: {options.PublicationDelayMinutes}, Max Retries: {options.MaxRetries}, Max Backoff Seconds: {options.MaxBackoffSeconds}, Metrics Port: {options.MetricsPort}, Raw Limit GB: {options.RawLimitGb}, History From: {options.HistoryFrom?.ToString("O") ?? "null"}, History To: {options.HistoryTo?.ToString("O") ?? "null"}");
        
        await logger.InfoAsync("collector_started", new { mode });

        if (mode.Equals("backfill", StringComparison.OrdinalIgnoreCase))
        {
            var from = options.HistoryFrom ?? DateTime.UtcNow.AddDays(-7).Date;
            var to = options.HistoryTo ?? DateTime.UtcNow.Date;
            for (var hour = from; hour < to; hour = hour.AddHours(1)) await ProcessHourAsync(hour, "history", source, store, metrics, publisher, options.Topic, token);
        }
        else
        {
            var cursor = new CursorStore(options.RawDirectory);
            var next = await cursor.ReadAsync(token) ?? DateTime.UtcNow.AddHours(-1).Date.AddHours(DateTime.UtcNow.Hour - 1);
            while (!token.IsCancellationRequested)
            {
                var closed = DateTime.UtcNow.AddHours(-1).AddMinutes(-options.PublicationDelayMinutes);
                if (next <= closed)
                {
                    await ProcessHourAsync(next, "stream", source, store, metrics, publisher, options.Topic, token);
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
        foreach (var file in Directory.EnumerateFiles(options.RawDirectory, "*.jsonl.gz", SearchOption.AllDirectories).OrderBy(x => x))
        {
            await using var input = File.OpenRead(file);
            await using var gzip = new System.IO.Compression.GZipStream(input, System.IO.Compression.CompressionMode.Decompress);
            using var reader = new StreamReader(gzip);
            string? line;
            while ((line = await reader.ReadLineAsync(token)) is not null)
            {
                using var doc = System.Text.Json.JsonDocument.Parse(line);
                var root = doc.RootElement;
                var time = DateTimeOffset.Parse(root.GetProperty("event_time").GetString()!);
                if (time < from || time >= to) continue;
                var item = new Collector.Domain.RawEvent(root.GetProperty("event_key").GetString()!, time, root.GetProperty("payload").GetRawText());
                try { await publisher.PublishAsync(item, options.ReplayTopic, token); }
                catch (Exception ex) { await logger.WarningAsync("replay_publish_failed", new { error = ex.Message }); }
                await Task.Delay(TimeSpan.FromMilliseconds(Math.Max(1, 1000 / Math.Max(0.01, options.ReplaySpeed))), token);
            }
        }
    }

    private static async Task ProcessHourAsync(DateTime hour, string partition, GhArchiveSource source, RawEventStore store, MetricsServer metrics, KafkaAvroPublisher? publisher, string topic, CancellationToken token)
    {
        try
        {
            var events = await source.ReadHourAsync(hour, token);
            await store.WriteHourAsync(hour, partition, events, token);
            if (publisher is not null)
            {
                foreach (var item in events)
                {
                    try { await publisher.PublishAsync(item, topic, token); }
                    catch (Exception ex) { metrics.Errors++; Console.WriteLine($"[WARN] Kafka publish failed: {ex.Message}"); }
                }
            }
        }
        catch (HttpRequestException ex) when (ex.StatusCode == System.Net.HttpStatusCode.NotFound || 
                                            ex.Message.Contains("404") || 
                                            ex.Message.Contains("Not Found"))
        {
            // Теперь эта строка гарантированно сработает в полночь или на пропущенных часах
            Console.WriteLine($"[WARN] Файл за {hour:yyyy-MM-dd} (час: {hour.Hour}) отсутствует на GH Archive (404). Пропускаем.");
        }
        catch (Exception ex)
        {
            metrics.Errors++;
            Console.WriteLine($"[ERROR] Критическая ошибка при обработке часа {hour:yyyy-MM-dd} (час: {hour.Hour}): {ex.Message}. Прерываем выполнение.");
            throw;
        }
    }

}

file sealed class CursorStore(string rawDirectory)
{
    private string Path => System.IO.Path.Combine(rawDirectory, "stream", "cursor.txt");
    public async Task<DateTime?> ReadAsync(CancellationToken token)
    {
        if (!File.Exists(Path)) return null;
        return DateTime.TryParse(await File.ReadAllTextAsync(Path, token), out var date) ? date.ToUniversalTime().AddHours(1) : null;
    }
    public Task WriteAsync(DateTime value, CancellationToken token)
    {
        Directory.CreateDirectory(System.IO.Path.GetDirectoryName(Path)!);
        return File.WriteAllTextAsync(Path, value.ToString("O"), token);
    }
}
