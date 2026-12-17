using Avro;
using Avro.Generic;
using Avro.IO;
using Collector.Domain;

namespace Collector.DataPreparation;

/// <summary>Checks that a record can be read across both supported Avro schema versions.</summary>
internal sealed class AvroCompatibilityChecker(RecordSchema schema, RecordSchema schemaV2)
{
    public bool TryCheck(RawEvent item, out long encodedBytes, out Exception? error)
    {
        encodedBytes = 0;
        error = null;
        try
        {
            var record = new GenericRecord(schema);
            record.Add("event_key", item.EventKey);
            record.Add("event_time", item.EventTime.UtcDateTime);
            record.Add("payload", item.Payload);
            using var output = new MemoryStream();
            var writer = new GenericDatumWriter<GenericRecord>(schema);
            var encoder = new BinaryEncoder(output);
            writer.Write(record, encoder);
            encoder.Flush();
            encodedBytes = output.Length;

            output.Position = 0;
            var compatibleReader = new GenericDatumReader<GenericRecord>(schema, schemaV2);
            _ = compatibleReader.Read(default!, new BinaryDecoder(output));

            var recordV2 = new GenericRecord(schemaV2);
            recordV2.Add("event_key", record["event_key"]);
            recordV2.Add("event_time", record["event_time"]);
            recordV2.Add("payload", record["payload"]);
            recordV2.Add("source", "gharchive");
            using var outputV2 = new MemoryStream();
            new GenericDatumWriter<GenericRecord>(schemaV2).Write(recordV2, new BinaryEncoder(outputV2));
            outputV2.Position = 0;
            _ = new GenericDatumReader<GenericRecord>(schemaV2, schema).Read(default!, new BinaryDecoder(outputV2));

            return true;
        }
        catch (Exception ex)
        {
            error = ex;
            return false;
        }
    }
}
