using System.IO.Compression;
using System.Text.Json;
using Collector.Configuration;
using Collector.Domain;
using Collector.Infrastructure;

namespace Collector.Sources;

public sealed class GhArchiveSource(CollectorOptions options, RetryingHttpClient http, JsonLogger logger, MetricsServer metrics)
{
    public async IAsyncEnumerable<RawEvent> ReadHourAsync(DateTime hour, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken token)
    {
        var uri = new Uri($"{options.Source.BaseUrl.TrimEnd('/')}/{hour:yyyy-MM-dd}-{hour.Hour}.json.gz");
        await using var response = await http.GetStreamAsync(uri, token);
        await using var gzip = new GZipStream(response, CompressionMode.Decompress);
        using var reader = new StreamReader(gzip);
        long got = 0, kept = 0;
        string? line;
        while ((line = await reader.ReadLineAsync(token)) is not null)
        {
            got++;
            RawEvent? item = null;
            try
            {
                using var document = JsonDocument.Parse(line);
                var root = document.RootElement;
                if (!root.TryGetProperty("type", out var type) || !options.Source.EventTypes.Contains(type.GetString() ?? "")) continue;
                if (!root.TryGetProperty("id", out var id) || !root.TryGetProperty("created_at", out var created)) continue;
                if (!DateTimeOffset.TryParse(created.GetString(), out var eventTime)) { metrics.Errors++; continue; }
                item = new RawEvent(id.ToString(), eventTime.ToUniversalTime(), line);
                kept++;
            }
            catch (JsonException ex)
            {
                metrics.Errors++;
                await logger.WarningAsync("invalid_source_event", new { hour, error = ex.Message });
            }
            if (item is not null) yield return item;
        }
        await logger.InfoAsync("poll", new { hour, got, kept });
    }
}
