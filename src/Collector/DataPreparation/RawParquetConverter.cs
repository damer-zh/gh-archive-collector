using Collector.Infrastructure;

namespace Collector.DataPreparation;

/// <summary>Converts raw gzip JSONL files into date-partitioned Parquet files.</summary>
internal sealed class RawParquetConverter
{
    public async Task<(int Files, int Partitions, long Written)> ConvertAsync(
        string rawDirectory,
        string outputRoot,
        CancellationToken token)
    {
        var files = Directory.GetFiles(rawDirectory, "*.jsonl.gz", SearchOption.AllDirectories);
        var totalWritten = 0L;
        var uniquePartitions = new HashSet<string>();

        foreach (var file in files)
        {
            var fileBatch = new Dictionary<string, List<ParquetEvent>>();

            await foreach (var line in GzipJsonlReader.ReadLinesAsync(file, token))
            {
                if (string.IsNullOrWhiteSpace(line)) continue;

                var item = RawEventJson.ParseStoredLine(line);
                var eventDate = item.EventDate.ToString("yyyy-MM-dd");
                if (!fileBatch.TryGetValue(eventDate, out var rows))
                    fileBatch[eventDate] = rows = [];

                rows.Add(new ParquetEvent(item.EventKey, item.EventTime, item.Payload));
            }

            foreach (var (eventDate, rows) in fileBatch)
            {
                uniquePartitions.Add(eventDate);
                totalWritten += rows.Count;

                var outputDirectory = Path.Combine(outputRoot, $"event_date={eventDate}");
                Directory.CreateDirectory(outputDirectory);
                var sourceFileName = Path.GetFileNameWithoutExtension(Path.GetFileNameWithoutExtension(file));
                var partialOutputPath = Path.Combine(outputDirectory, $"events_{sourceFileName}.parquet");

                await AtomicParquetWriter.WriteAsync(rows, partialOutputPath, token);
            }
        }

        return (files.Length, uniquePartitions.Count, totalWritten);
    }

    private sealed record ParquetEvent(string event_key, DateTimeOffset event_time, string payload);
}
