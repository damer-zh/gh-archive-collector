using System.Text.Json;
using Collector.Domain;

namespace Collector.Infrastructure;

public static class RawEventJson
{
    public static (string EventType, string Repository) ParseDimensions(string payload)
    {
        using var document = JsonDocument.Parse(payload);
        var root = document.RootElement;
        var eventType = root.TryGetProperty("type", out var type) ? type.GetString() ?? "unknown" : "unknown";
        var repository = root.TryGetProperty("repo", out var repo) && repo.TryGetProperty("name", out var name)
            ? name.GetString() ?? "unknown"
            : "unknown";
        return (eventType, repository);
    }

    public static RawEvent ParseStoredLine(string line)
    {
        using var document = JsonDocument.Parse(line);
        var root = document.RootElement;
        return new RawEvent(
            root.GetProperty("event_key").GetString()!,
            DateTimeOffset.Parse(root.GetProperty("event_time").GetString()!, System.Globalization.CultureInfo.InvariantCulture),
            root.GetProperty("payload").GetRawText());
    }
}
