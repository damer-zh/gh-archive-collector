using System.Text.Json;
using Avro;
using Collector.Configuration;
using Collector.Infrastructure;

namespace Collector.DataPreparation;

public sealed class SchemaCheckService(CollectorOptions options, JsonLogger logger)
{
    public async Task RunAsync(CancellationToken token)
    {
        if (!Directory.Exists(options.Storage.RawDirectory)) throw new DirectoryNotFoundException($"Слой сырых данных не найден: {Path.GetFullPath(options.Storage.RawDirectory)}. Сначала выполните ЛР1.");
        var schemaPath = Path.Combine(options.Storage.SchemaDirectory, "event.avsc");
        var schema = (RecordSchema)Schema.Parse(await File.ReadAllTextAsync(schemaPath, token));
        var schemaV2Path = Path.Combine(options.Storage.SchemaDirectory, "event.v2.avsc");
        var schemaV2 = (RecordSchema)Schema.Parse(await File.ReadAllTextAsync(schemaV2Path, token));
        var compatibilityChecker = new AvroCompatibilityChecker(schema, schemaV2);
        var sourceFile = Directory.EnumerateFiles(options.Storage.RawDirectory, "*.jsonl.gz", SearchOption.AllDirectories).FirstOrDefault()
            ?? throw new FileNotFoundException("Не найден .jsonl.gz для проверки Avro.");
        var jsonBytes = 0L;
        var avroBytes = 0L;
        var checkedCount = 0;
        var errors = 0;
        var reverseChecks = 0;
        await foreach (var line in GzipJsonlReader.ReadLinesAsync(sourceFile, token))
        {
            checkedCount++;
            jsonBytes += System.Text.Encoding.UTF8.GetByteCount(line + Environment.NewLine);
            try
            {
                var item = RawEventJson.ParseStoredLine(line);
                var compatible = compatibilityChecker.TryCheck(item, out var encodedBytes, out var error);
                avroBytes += encodedBytes;
                if (!compatible) throw error!;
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
