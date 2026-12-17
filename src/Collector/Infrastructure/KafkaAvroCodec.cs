using System.Buffers.Binary;
using Avro;
using Avro.Generic;
using Avro.IO;
using Collector.Domain;

namespace Collector.Infrastructure;

/// <summary>Encodes and decodes the event schema using Confluent's Avro wire format.</summary>
internal static class KafkaAvroCodec
{
    private const int HeaderLength = 5;

    public static byte[] Encode(RawEvent item, RecordSchema schema, int schemaId)
    {
        var record = new GenericRecord(schema);
        record.Add("event_key", item.EventKey);
        record.Add("event_time", item.EventTime.UtcDateTime);
        record.Add("payload", item.Payload);
        record.Add("source", "gharchive");

        using var body = new MemoryStream();
        body.WriteByte(0);
        Span<byte> idBytes = stackalloc byte[sizeof(int)];
        BinaryPrimitives.WriteInt32BigEndian(idBytes, schemaId);
        body.Write(idBytes);
        new GenericDatumWriter<GenericRecord>(schema).Write(record, new BinaryEncoder(body));
        return body.ToArray();
    }

    public static RawEvent Decode(byte[] message, RecordSchema schema)
    {
        if (message.Length < HeaderLength || message[0] != 0)
            throw new InvalidDataException("Ожидался Confluent Avro wire format.");

        using var body = new MemoryStream(message, HeaderLength, message.Length - HeaderLength, writable: false);
        var record = new GenericDatumReader<GenericRecord>(schema, schema).Read(null!, new BinaryDecoder(body));
        var eventKey = Convert.ToString(record["event_key"])
            ?? throw new InvalidDataException("event_key отсутствует");
        var eventTime = record["event_time"] switch
        {
            DateTime value => new DateTimeOffset(DateTime.SpecifyKind(value, DateTimeKind.Utc)),
            DateTimeOffset value => value.ToUniversalTime(),
            long value => DateTimeOffset.FromUnixTimeMilliseconds(value),
            _ => throw new InvalidDataException("event_time имеет неподдерживаемый тип")
        };
        var payload = Convert.ToString(record["payload"]) ?? "{}";
        return new RawEvent(eventKey, eventTime, payload);
    }
}
