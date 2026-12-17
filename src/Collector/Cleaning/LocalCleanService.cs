using Collector.Configuration;
using Collector.Infrastructure;

namespace Collector.Cleaning;

/// <summary>Локальный эквивалент шага ЛР3 для проверки без Garage/DuckDB.</summary>
public sealed class LocalCleanService(CollectorOptions options, JsonLogger logger)
{
    public async Task RunAsync(CancellationToken token)
    {
        if (!Directory.Exists(options.Storage.RawDirectory))
            throw new DirectoryNotFoundException($"Слой сырья не найден: {Path.GetFullPath(options.Storage.RawDirectory)}");

        var inputFiles = Directory.GetFiles(options.Storage.RawDirectory, "*.jsonl.gz", SearchOption.AllDirectories);
        var targetDirectory = Path.GetFullPath(Path.Combine(options.Storage.LakeDirectory, "clean", "events"));
        var stagingRoot = Path.Combine(
            Path.GetDirectoryName(targetDirectory)!,
            $".events.{Guid.NewGuid():N}.staging");
        var stagingLakeDirectory = Path.Combine(stagingRoot, "lake");
        var spoolDirectory = Path.Combine(stagingRoot, "spool");

        Directory.CreateDirectory(stagingRoot);
        try
        {
            var cleanStore = new CleanEventParquetStore(stagingLakeDirectory);
            await using var spool = new CleanEventSpool(spoolDirectory);
            var ingestor = new RawEventCleanIngestor();
            await ingestor.IngestAsync(inputFiles, spool, token);

            await spool.CompleteWritingAsync(token);
            var uniqueEvents = await spool.WriteLatestEventsAsync(cleanStore, token);

            var stagingOutput = Path.Combine(stagingLakeDirectory, "clean", "events");
            Directory.CreateDirectory(stagingOutput);
            AtomicDirectoryPublisher.Publish(stagingOutput, targetDirectory);

            await logger.InfoAsync("local_clean_completed", new { inputFiles = inputFiles.Length, uniqueEvents, outputRoot = targetDirectory });
        }
        finally
        {
            if (Directory.Exists(stagingRoot)) Directory.Delete(stagingRoot, recursive: true);
        }
    }
}
