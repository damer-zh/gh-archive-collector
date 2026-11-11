using System.IO.Compression;
using System.Text.Json;
using Collector.Configuration;
using Collector.Domain;
using Collector.Infrastructure;

namespace Collector.Sources;

public sealed class GhArchiveSource(CollectorOptions options, RetryingHttpClient http, JsonLogger logger, MetricsServer metrics)
{
    public async Task<IReadOnlyList<RawEvent>> ReadHourAsync(DateTime hour, CancellationToken token)
    {
        var uri = new Uri($"{options.BaseUrl.TrimEnd('/')}/{hour:yyyy-MM-dd}-{hour.Hour}.json.gz");
        await using var response = await http.GetStreamAsync(uri, token);
        await using var gzip = new GZipStream(response, CompressionMode.Decompress);
        using var reader = new StreamReader(gzip);
        var result = new List<RawEvent>();
        string? line;
        while ((line = await reader.ReadLineAsync(token)) is not null)
        {
            try
            {
                using var document = JsonDocument.Parse(line);
                var root = document.RootElement;
                if (!root.TryGetProperty("type", out var type) || !options.EventTypes.Contains(type.GetString() ?? "")) continue;
                if (!root.TryGetProperty("id", out var id) || !root.TryGetProperty("created_at", out var created)) continue;
                if (!DateTimeOffset.TryParse(created.GetString(), out var eventTime)) { metrics.Errors++; continue; }
                result.Add(new RawEvent(id.ToString(), eventTime.ToUniversalTime(), line));
            }
            catch (JsonException ex)
            {
                metrics.Errors++;
                await logger.WarningAsync("invalid_source_event", new { hour, error = ex.Message });
            }
        }
        return result;
    }
}
