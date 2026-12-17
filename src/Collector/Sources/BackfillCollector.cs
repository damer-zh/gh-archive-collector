using Collector.Configuration;
using Collector.Infrastructure;
using Collector.Storage;

namespace Collector.Sources;

/// <summary>Processes the configured historical range one archive hour at a time.</summary>
internal sealed class BackfillCollector(
    CollectorOptions options,
    HourProcessor processor,
    GhArchiveSource source,
    RawEventStore store,
    MetricsServer metrics,
    KafkaAvroPublisher? publisher)
{
    public async Task RunAsync(CancellationToken token)
    {
        var from = options.Source.HistoryFrom ?? DateTime.UtcNow.AddDays(-7).Date;
        var to = options.Source.HistoryTo ?? DateTime.UtcNow.Date;

        for (var hour = from; hour < to; hour = hour.AddHours(1))
            await processor.ProcessAsync(hour, "history", source, store, metrics, publisher, options.Kafka.Topic, token);
    }
}
