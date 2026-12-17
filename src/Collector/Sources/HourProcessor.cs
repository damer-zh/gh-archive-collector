using Confluent.Kafka;
using Collector.Configuration;
using Collector.Infrastructure;
using Collector.Storage;

namespace Collector.Sources;

/// <summary>Processes one closed archive hour, including retry and optional Kafka publication.</summary>
internal sealed class HourProcessor(CollectorOptions options, JsonLogger logger)
{
    public async Task ProcessAsync(
        DateTime hour,
        string partition,
        GhArchiveSource source,
        RawEventStore store,
        MetricsServer metrics,
        KafkaAvroPublisher? publisher,
        string topic,
        CancellationToken token)
    {
        while (true)
        {
            try
            {
                await store.WriteHourAsync(hour, partition, source.ReadHourAsync(hour, token), token);
                if (publisher is not null)
                    await PublishHourAsync(hour, partition, publisher, topic, token);
                await logger.InfoAsync("closed", new { hour, partition });
                return;
            }
            catch (Exception ex) when (ex is HttpRequestException or InvalidDataException or EndOfStreamException or KafkaException ||
                                       ex is TaskCanceledException && !token.IsCancellationRequested)
            {
                metrics.Errors++;
                await logger.WarningAsync("hour_retry", new { hour, error = ex.Message, delaySeconds = options.Source.PollSeconds });
                await Task.Delay(TimeSpan.FromSeconds(options.Source.PollSeconds), token);
            }
        }
    }

    private async Task PublishHourAsync(
        DateTime hour, string partition, KafkaAvroPublisher publisher, string topic, CancellationToken token)
    {
        var path = Path.Combine(options.Storage.RawDirectory, partition, $"dt={hour:yyyy-MM-dd}",
            $"hour={hour:HH}", $"events-{hour:yyyyMMddHH}.jsonl.gz");
        await foreach (var line in GzipJsonlReader.ReadLinesAsync(path, token))
        {
            var item = RawEventJson.ParseStoredLine(line);
            await publisher.PublishAsync(item, topic, token);
        }
    }
}
