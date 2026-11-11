using System.IO.Compression;
using System.Text.Json;
using Avro;
using Avro.Generic;
using Avro.IO;
using Collector.Configuration;
using Collector.Infrastructure;

namespace Collector.Lab2;

public sealed class SchemaCheckService(CollectorOptions options, JsonLogger logger)
{
    public async Task RunAsync(CancellationToken token)
    {
        if (!Directory.Exists(options.RawDirectory)) throw new DirectoryNotFoundException($"Слой сырых данных не найден: {Path.GetFullPath(options.RawDirectory)}. Сначала выполните ЛР1.");
        var schemaPath = Path.Combine(options.SchemaDirectory, "event.avsc");
        var schema = (RecordSchema)Schema.Parse(await File.ReadAllTextAsync(schemaPath, token));
        var schemaV2Path = Path.Combine(options.SchemaDirectory, "event.v2.avsc");
        var schemaV2 = (RecordSchema)Schema.Parse(await File.ReadAllTextAsync(schemaV2Path, token));
        var sourceFile = Directory.EnumerateFiles(options.RawDirectory, "*.jsonl.gz", SearchOption.AllDirectories).FirstOrDefault()
            ?? throw new FileNotFoundException("Не найден .jsonl.gz для проверки Avro.");
        var jsonBytes = 0L;
        var avroBytes = 0L;
        var checkedCount = 0;
        var errors = 0;
        var reverseChecks = 0;
        await using var input = File.OpenRead(sourceFile);
        await using var gzip = new GZipStream(input, CompressionMode.Decompress);
        using var reader = new StreamReader(gzip);
        string? line;
        while ((line = await reader.ReadLineAsync(token)) is not null)
        {
            checkedCount++;
            jsonBytes += System.Text.Encoding.UTF8.GetByteCount(line + Environment.NewLine);
            try
            {
                using var document = JsonDocument.Parse(line);
                var root = document.RootElement;
                var record = new GenericRecord(schema);
                record.Add("event_key", root.GetProperty("event_key").GetString() ?? "");
                record.Add("event_time", DateTimeOffset.Parse(root.GetProperty("event_time").GetString()!).UtcDateTime);
                record.Add("payload", root.GetProperty("payload").GetRawText());
                using var output = new MemoryStream();
                var writer = new GenericDatumWriter<GenericRecord>(schema);
                var encoder = new BinaryEncoder(output);
                writer.Write(record, encoder);
                encoder.Flush();
                avroBytes += output.Length;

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
                reverseChecks++;
            }
            catch (Exception ex)
            {
                errors++;
                await logger.WarningAsync("avro_event_rejected", new { sourceFile, line = checkedCount, error = ex.Message });
            }
        }
        Console.WriteLine(JsonSerializer.Serialize(new { sourceFile, checkedCount, errors, jsonBytes, avroBytes, reverseChecks, schemaCompatibility = "v1 -> v2 и v2 -> v1 совместимы; source имеет default, лишнее поле v2 игнорируется v1" }));
    }
}
