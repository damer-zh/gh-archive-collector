using Collector.Domain;
using Collector.Infrastructure;

namespace Collector.Streaming;

internal sealed class StreamingWindowState
{
    private static readonly TimeSpan Window = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan Watermark = TimeSpan.FromMinutes(15);

    public DateTimeOffset? MaxEventTime { get; set; }
    public Dictionary<string, PendingWindow> Windows { get; set; } = [];

    public void Add(RawEvent item)
    {
        if (MaxEventTime is null || item.EventTime > MaxEventTime)
            MaxEventTime = item.EventTime;

        var start = Floor(item.EventTime.UtcDateTime, Window);
        var (eventType, repository) = RawEventJson.ParseDimensions(item.Payload);
        var key = $"{start:O}|{eventType}|{repository}";
        if (!Windows.TryGetValue(key, out var window))
        {
            window = new PendingWindow(start, start + Window, eventType, repository);
            Windows[key] = window;
        }

        window.Keys.Add(item.EventKey);
    }

    public KeyValuePair<string, PendingWindow>[] GetClosedWindows()
    {
        if (MaxEventTime is null) return [];
        var watermark = MaxEventTime.Value - Watermark;
        return Windows.Where(entry => entry.Value.End <= watermark).ToArray();
    }

    public void Remove(string key) => Windows.Remove(key);

    private static DateTime Floor(DateTime value, TimeSpan size) =>
        new(value.Ticks - value.Ticks % size.Ticks, DateTimeKind.Utc);
}

internal sealed class PendingWindow
{
    public DateTime Start { get; set; }
    public DateTime End { get; set; }
    public string EventType { get; set; } = string.Empty;
    public string Repository { get; set; } = string.Empty;
    public HashSet<string> Keys { get; set; } = [];

    public PendingWindow() { }

    public PendingWindow(DateTime start, DateTime end, string eventType, string repository)
    {
        Start = start;
        End = end;
        EventType = eventType;
        Repository = repository;
    }
}
