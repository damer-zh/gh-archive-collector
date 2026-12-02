using Avro;
using Avro.Generic;
using Avro.IO;
using Confluent.Kafka;
using Collector.Configuration;

namespace Collector.Lab6;

public sealed class KafkaAvroConsumer : IDisposable
{
    private readonly IConsumer<string, byte[]> consumer;
    private readonly RecordSchema schema;

    public KafkaAvroConsumer(CollectorOptions options, string groupId)
    {
        schema = (RecordSchema)Schema.Parse(File.ReadAllText(Path.Combine(options.SchemaDirectory, "event.v2.avsc")));
        consumer = new ConsumerBuilder<string, byte[]>(new ConsumerConfig
        {
            BootstrapServers = options.BrokerBootstrap,
            GroupId = groupId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
            EnablePartitionEof = false
        }).Build();
    }

    public void Subscribe(string topic) => consumer.Subscribe(topic);

    public (RawTopicEvent Event, ConsumeResult<string, byte[]> Message)? Poll(TimeSpan timeout)
    {
        var message = consumer.Consume(timeout);
        if (message is null) return null;
        if (message.IsPartitionEOF) return null;
        var bytes = message.Message.Value;
        if (bytes.Length < 5 || bytes[0] != 0) throw new InvalidDataException("Ожидался Confluent Avro wire format.");
        using var body = new MemoryStream(bytes, 5, bytes.Length - 5, writable: false);
        var record = new GenericDatumReader<GenericRecord>(schema, schema).Read(null!, new BinaryDecoder(body));
        var key = Convert.ToString(record["event_key"]) ?? throw new InvalidDataException("event_key отсутствует");
        var eventTime = record["event_time"] switch
        {
            DateTime value => new DateTimeOffset(DateTime.SpecifyKind(value, DateTimeKind.Utc)),
            DateTimeOffset value => value.ToUniversalTime(),
            long value => DateTimeOffset.FromUnixTimeMilliseconds(value),
            _ => throw new InvalidDataException("event_time имеет неподдерживаемый тип")
        };
        var payload = Convert.ToString(record["payload"]) ?? "{}";
        return (new RawTopicEvent(key, eventTime, payload), message);
    }

    public void Commit(ConsumeResult<string, byte[]> message) => consumer.Commit(message);
    public void Dispose() => consumer.Close();
}

public sealed record RawTopicEvent(string EventKey, DateTimeOffset EventTime, string Payload);
