using System.IO.Compression;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Collector.Configuration;
using Collector.Domain;
using Collector.Infrastructure;

namespace Collector.Storage;

public sealed class RawEventStore(CollectorOptions options, MetricsServer metrics, JsonLogger logger)
{
    public async Task<bool> WriteHourAsync(DateTime hour, string partition, IAsyncEnumerable<RawEvent> events, CancellationToken token)
    {
        var limitBytes = checked((long)(options.Storage.RawLimitGb * 1024 * 1024 * 1024));
        var directory = Path.Combine(options.Storage.RawDirectory, partition, $"dt={hour:yyyy-MM-dd}", $"hour={hour:HH}");
        Directory.CreateDirectory(directory);
        var target = Path.Combine(directory, $"events-{hour:yyyyMMddHH}.jsonl.gz");
        if (File.Exists(target)) return false;
        var temporary = target + ".tmp";
        long writtenEvents = 0;
        try
        {
            await using (var file = File.Create(temporary))
            {
                await using var gzip = new GZipStream(file, CompressionLevel.Optimal);
                await using var writer = new StreamWriter(gzip);
                await foreach (var item in events.WithCancellation(token))
                {
                    using var payload = JsonDocument.Parse(item.Payload);
                    await writer.WriteLineAsync(JsonSerializer.Serialize(new { event_key = item.EventKey, event_time = item.EventTime, received_at = DateTimeOffset.UtcNow, source = "github", payload = payload.RootElement }));
                    writtenEvents++;
                }
                await writer.FlushAsync(token);
            }
            var incoming = new FileInfo(temporary).Length;
            if (incoming > limitBytes) throw new IOException($"Один час превышает лимит {options.Storage.RawLimitGb:0.###} GB.");
            var closed = new[] { "stream", "history" }
                .SelectMany(name => Directory.Exists(Path.Combine(options.Storage.RawDirectory, name))
                    ? Directory.EnumerateFiles(Path.Combine(options.Storage.RawDirectory, name), "*.jsonl.gz", SearchOption.AllDirectories)
                    : Enumerable.Empty<string>())
                .OrderBy(path => Path.GetFileName(path), StringComparer.Ordinal).ToList();
            var currentBytes = closed.Sum(path => new FileInfo(path).Length);
            foreach (var old in closed)
            {
                if (currentBytes + incoming <= limitBytes) break;
                // With lake synchronization enabled, never rotate a file until its upload is confirmed.
                var marker = GetSyncMarkerPath(old);
                if (!string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("COLLECTOR_LAKE_PREFIX")) && !File.Exists(marker))
                    continue;
                var size = new FileInfo(old).Length;
                File.Delete(old);
                if (File.Exists(marker)) File.Delete(marker);
                currentBytes -= size;
                await logger.InfoAsync("rotated", new { file = old, bytes = size });
            }
            if (currentBytes + incoming > limitBytes)
                throw new IOException("Лимит сырья достигнут, а закрытые файлы ещё не скопированы в озеро.");
            File.Move(temporary, target, true);
            metrics.Events += writtenEvents;
            metrics.LastSuccess = DateTimeOffset.UtcNow;
            return true;
        }
        catch
        {
            try
            {
                File.Delete(temporary);
            }
            catch (IOException) { }
            catch (UnauthorizedAccessException) { }

            throw;
        }
    }

    private string GetSyncMarkerPath(string file)
    {
        var relative = Path.GetRelativePath(options.Storage.RawDirectory, file).Replace('\\', '/');
        var hash = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(relative))).ToLowerInvariant();
        return Path.Combine(options.Storage.RawDirectory, "state", "synced", hash);
    }
}
