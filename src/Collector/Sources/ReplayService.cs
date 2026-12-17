using Collector.Configuration;
using Collector.Infrastructure;

namespace Collector.Sources;

/// <summary>Replays stored raw events to Kafka within the configured time range.</summary>
public sealed class ReplayService(CollectorOptions options)
{
    public async Task RunAsync(CancellationToken token)
    {
        await using var publisher = new KafkaAvroPublisher(options, Path.Combine(options.Storage.SchemaDirectory, "event.v2.avsc"));
        var from = options.Source.HistoryFrom ?? DateTime.UtcNow.Date.AddDays(-1);
        var to = options.Source.HistoryTo ?? from.AddHours(1);
        var files = Directory.EnumerateFiles(options.Storage.RawDirectory, "*.jsonl.gz", SearchOption.AllDirectories)
            .OrderBy(path => path);

        foreach (var file in files)
        {
            await foreach (var line in GzipJsonlReader.ReadLinesAsync(file, token))
            {
                var item = RawEventJson.ParseStoredLine(line);
                if (item.EventTime < from || item.EventTime >= to) continue;
                await publisher.PublishAsync(item, options.Kafka.ReplayTopic, token);
                await Task.Delay(TimeSpan.FromMilliseconds(Math.Max(1, 1000 / Math.Max(0.01, options.Source.ReplaySpeed))), token);
            }
        }
    }
}
