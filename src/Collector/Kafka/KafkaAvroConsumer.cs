using Avro;
using Confluent.Kafka;
using Collector.Configuration;
using Collector.Domain;
using Collector.Infrastructure;

namespace Collector.Kafka;

public sealed class KafkaAvroConsumer : IDisposable
{
    private readonly IConsumer<string, byte[]> consumer;
    private readonly RecordSchema schema;

    public KafkaAvroConsumer(CollectorOptions options, string groupId)
    {
        schema = (RecordSchema)Schema.Parse(File.ReadAllText(Path.Combine(options.Storage.SchemaDirectory, "event.v2.avsc")));
        consumer = new ConsumerBuilder<string, byte[]>(new ConsumerConfig
        {
            BootstrapServers = options.Kafka.BrokerBootstrap,
            GroupId = groupId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
            EnablePartitionEof = false
        }).Build();
    }

    public void Subscribe(string topic) => consumer.Subscribe(topic);

    public (RawEvent Event, ConsumeResult<string, byte[]> Message)? Poll(TimeSpan timeout)
    {
        var message = consumer.Consume(timeout);
        if (message is null) return null;
        if (message.IsPartitionEOF) return null;
        return (KafkaAvroCodec.Decode(message.Message.Value, schema), message);
    }

    public void Commit(ConsumeResult<string, byte[]> message) => consumer.Commit(message);
    public void Dispose() => consumer.Close();
}
