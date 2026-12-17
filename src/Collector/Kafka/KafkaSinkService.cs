using Confluent.Kafka;
using Collector.Configuration;
using Collector.Infrastructure;
using Collector.Storage;

namespace Collector.Kafka;

public sealed class KafkaSinkService(CollectorOptions options, JsonLogger logger)
{
    private const int BatchSize = 1000;
    private static readonly TimeSpan FlushInterval = TimeSpan.FromSeconds(10);

    public async Task RunAsync(CancellationToken token)
    {
        using var consumer = new KafkaAvroConsumer(options, "sink");
        consumer.Subscribe(options.Kafka.Topic);
        var store = new TopicEventParquetStore(options.Storage.LakeDirectory);
        var pending = new List<PendingTopicEvent>();
        var lastFlush = DateTimeOffset.UtcNow;
        while (!token.IsCancellationRequested)
        {
            var result = consumer.Poll(TimeSpan.FromSeconds(1));
            if (result is not null)
            {
                var (item, message) = result.Value;
                pending.Add(new PendingTopicEvent(
                    new TopicParquetEvent(item.EventKey, item.EventTime, item.Payload),
                    message));
            }

            if (pending.Count >= BatchSize ||
                (pending.Count > 0 && DateTimeOffset.UtcNow - lastFlush >= FlushInterval))
            {
                await FlushPendingAsync(pending, store, consumer, token);
                lastFlush = DateTimeOffset.UtcNow;
            }
        }

        var flushedGroups = await FlushPendingAsync(pending, store, consumer, CancellationToken.None);
        await logger.InfoAsync("kafka_sink_stopped", new { flushedGroups });
    }

    private static async Task<int> FlushPendingAsync(
        List<PendingTopicEvent> pending,
        TopicEventParquetStore store,
        KafkaAvroConsumer consumer,
        CancellationToken token)
    {
        if (pending.Count == 0) return 0;

        var groupCount = await store.WriteBatchAsync(pending.Select(entry => entry.Row).ToArray(), token);

        foreach (var partition in pending
                     .GroupBy(entry => entry.Message.TopicPartition)
                     .Select(group => group.OrderBy(entry => entry.Message.Offset).Last()))
        {
            consumer.Commit(partition.Message);
        }

        pending.Clear();
        return groupCount;
    }

    private sealed record PendingTopicEvent(TopicParquetEvent Row, ConsumeResult<string, byte[]> Message);
}
