using System.IO.Compression;
using System.Text.Json;
using Parquet.Serialization;
using Collector.Configuration;
using Collector.Infrastructure;

namespace Collector.Lab2;

public sealed class ParquetConversionService(CollectorOptions options, JsonLogger logger)
{
    public async Task RunAsync(CancellationToken token)
    {
        if (!Directory.Exists(options.RawDirectory)) 
            throw new DirectoryNotFoundException($"Слой сырых данных не найден: {Path.GetFullPath(options.RawDirectory)}. Сначала выполните ЛР1.");
        
        if (Directory.Exists(options.ParquetDirectory)) 
            Directory.Delete(options.ParquetDirectory, recursive: true);
        
        Directory.CreateDirectory(options.ParquetDirectory);
        
        // Получаем список файлов в массив, чтобы избежать повторных чтений директории
        var files = Directory.GetFiles(options.RawDirectory, "*.jsonl.gz", SearchOption.AllDirectories);
        var totalWritten = 0L;
        var uniquePartitions = new HashSet<string>();

        foreach (var file in files)
        {
            // Локальный словарь для пакета из ОДНОГО файла
            var fileBatch = new Dictionary<string, List<ParquetEvent>>();

            await using (var input = File.OpenRead(file))
            await using (var gzip = new GZipStream(input, CompressionMode.Decompress))
            using (var reader = new StreamReader(gzip))
            {
                string? line;
                while ((line = await reader.ReadLineAsync(token)) is not null)
                {
                    if (string.IsNullOrWhiteSpace(line)) continue;

                    using var doc = JsonDocument.Parse(line);
                    var root = doc.RootElement;
                    
                    var eventTimeStr = root.GetProperty("event_time").GetString()!;
                    var dto = DateTimeOffset.Parse(eventTimeStr);
                    var eventDate = dto.UtcDateTime.ToString("yyyy-MM-dd");

                    if (!fileBatch.TryGetValue(eventDate, out var rows))
                    {
                        fileBatch[eventDate] = rows = new List<ParquetEvent>();
                    }

                    rows.Add(new ParquetEvent(
                        root.GetProperty("event_key").GetString() ?? "",
                        dto,
                        root.GetProperty("payload").GetRawText()));
                }
            }

            // Записываем собранную порцию данных из текущего файла на диск
            foreach (var (eventDate, rows) in fileBatch)
            {
                uniquePartitions.Add(eventDate);
                totalWritten += rows.Count;

                var outputDirectory = Path.Combine(options.ParquetDirectory, $"event_date={eventDate}");
                Directory.CreateDirectory(outputDirectory);
                var outputPath = Path.Combine(outputDirectory, "events.parquet");

                // Если файл уже существует, открываем в режиме Append (если библиотека поддерживает), 
                // иначе создаем уникальный файл для каждого исходного архива, чтобы избежать коллизий записи.
                // Самый надежный подход в Data Engineering для MapReduce-подобных задач: 
                // называть файлы по имени исходного архива или Guid.
                var sourceFileName = Path.GetFileNameWithoutExtension(Path.GetFileNameWithoutExtension(file));
                var partialOutputPath = Path.Combine(outputDirectory, $"events_{sourceFileName}.parquet");

                await ParquetSerializer.SerializeAsync(rows, partialOutputPath, new ParquetSerializerOptions(), token);
            }

            // Принудительно очищаем коллекцию и даем понять GC, что память можно освободить
            fileBatch.Clear();
        }

        await logger.InfoAsync("parquet_conversion_completed", new 
        { 
            files = files.Length, 
            partitions = uniquePartitions.Count, 
            written = totalWritten 
        });
    }

    private sealed record ParquetEvent(string event_key, DateTimeOffset event_time, string payload);
}
