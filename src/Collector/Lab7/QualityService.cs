using Parquet.Serialization;
using Collector.Infrastructure;

namespace Collector.Lab7;

public sealed class QualityService(JsonLogger logger)
{
    public async Task RunAsync(string day, CancellationToken token)
    {
        var root = Path.Combine("data", "lake", "clean", "events", $"event_date={day}");
        var files = Directory.Exists(root) ? Directory.EnumerateFiles(root, "*.parquet") : [];
        var count = 0;
        DateTimeOffset? last = null;
        foreach (var file in files)
        {
            var rows = await ParquetSerializer.DeserializeAsync<QualityEvent>(file, new ParquetSerializerOptions(), token);
            foreach (var row in rows)
            {
                if (string.IsNullOrWhiteSpace(row.event_key) || row.event_time == default) throw new InvalidDataException("quality failed: обязательное поле пусто");
                if (row.event_time.UtcDateTime.Date != DateTime.Parse(day).Date) throw new InvalidDataException("quality failed: event_time вне диапазона суток");
                if (last is null || row.event_time > last) last = row.event_time;
                count++;
            }
        }
        if (count == 0 || last is null) throw new InvalidDataException("quality failed: нет событий или нарушена freshness");
        await logger.InfoAsync("csharp_quality_passed", new { day, count, lastEvent = last });
    }

    public sealed class QualityEvent
    {
        public string event_key { get; set; } = "";
        public DateTimeOffset event_time { get; set; }
        public string payload { get; set; } = "";
        public DateTime event_date { get; set; }
    }
}
