using System.IO.Compression;
using System.Text.Json;
using Collector.Configuration;
using Collector.Domain;
using Collector.Infrastructure;

namespace Collector.Storage;

public sealed class RawEventStore(CollectorOptions options, MetricsServer metrics)
{
    public async Task<bool> WriteHourAsync(DateTime hour, string partition, IReadOnlyList<RawEvent> events, CancellationToken token)
    {
        var limitBytes = checked((long)(options.RawLimitGb * 1024 * 1024 * 1024));
        var currentBytes = Directory.Exists(options.RawDirectory)
            ? Directory.EnumerateFiles(options.RawDirectory, "*", SearchOption.AllDirectories).Sum(file => new FileInfo(file).Length)
            : 0L;
        if (currentBytes >= limitBytes)
            throw new IOException($"Лимит слоя сырья {options.RawLimitGb:0.###} GB достигнут: {currentBytes} bytes.");

        var directory = Path.Combine(options.RawDirectory, partition, $"dt={hour:yyyy-MM-dd}", $"hour={hour:HH}");
        Directory.CreateDirectory(directory);
        var target = Path.Combine(directory, $"events-{hour:yyyyMMddHH}.jsonl.gz");
        if (File.Exists(target)) return false;
        var temporary = target + ".tmp";
        try
        {
            await using (var file = File.Create(temporary))
            {
                await using var gzip = new GZipStream(file, CompressionLevel.Optimal);
                await using var writer = new StreamWriter(gzip);
                foreach (var item in events)
                {
                    using var payload = JsonDocument.Parse(item.Payload);
                    await writer.WriteLineAsync(JsonSerializer.Serialize(new { event_key = item.EventKey, event_time = item.EventTime, payload = payload.RootElement }));
                    metrics.Events++;
                }
                await writer.FlushAsync(token);
            }
            if (new FileInfo(temporary).Length + currentBytes > limitBytes)
                throw new IOException($"Час {hour:O} превышает лимит слоя сырья {options.RawLimitGb:0.###} GB.");
            File.Move(temporary, target, true);
            metrics.LastSuccess = DateTimeOffset.UtcNow;
            return true;
        }
        catch
        {
            if (File.Exists(temporary)) File.Delete(temporary);
            throw;
        }
    }
}
