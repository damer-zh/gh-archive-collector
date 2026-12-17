using Collector.Configuration;
using Collector.Kafka;

namespace Collector.Streaming;

public sealed class StreamingAggregationService(Collector.Configuration.CollectorOptions options)
{
    public async Task RunAsync(CancellationToken token)
    {
        var checkpointPath = Environment.GetEnvironmentVariable("STREAM_CHECKPOINT") ?? Path.Combine("data", "stream", "state.json");
        var checkpoint = new StreamCheckpointStore(checkpointPath);
        var state = await checkpoint.LoadAsync(token);
        var aggregateStore = new RealtimeAggregateStore(options.Storage.LakeDirectory);
        using var consumer = new KafkaAvroConsumer(options, "stream-csharp");
        consumer.Subscribe(options.Kafka.Topic);
        try
        {
            while (!token.IsCancellationRequested)
            {
                var result = consumer.Poll(TimeSpan.FromSeconds(1));
                if (result is null) continue;
                var (item, message) = result.Value;
                state.Add(item);
                foreach (var entry in state.GetClosedWindows())
                {
                    await aggregateStore.WriteAsync(entry.Value, token);
                    state.Remove(entry.Key);
                }
                await checkpoint.SaveAsync(state, token);
                consumer.Commit(message);
            }
        }
        finally
        {
            await checkpoint.SaveAsync(state, CancellationToken.None);
        }
    }
}
