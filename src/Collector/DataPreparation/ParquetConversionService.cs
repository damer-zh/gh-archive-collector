using Collector.Configuration;
using Collector.Infrastructure;

namespace Collector.DataPreparation;

public sealed class ParquetConversionService(CollectorOptions options, JsonLogger logger)
{
    public async Task RunAsync(CancellationToken token)
    {
        if (!Directory.Exists(options.Storage.RawDirectory)) 
            throw new DirectoryNotFoundException($"Слой сырых данных не найден: {Path.GetFullPath(options.Storage.RawDirectory)}. Сначала выполните ЛР1.");

        var targetDirectory = Path.GetFullPath(options.Storage.ParquetDirectory);
        var parentDirectory = Path.GetDirectoryName(targetDirectory)!;
        Directory.CreateDirectory(parentDirectory);
        var stagingDirectory = Path.Combine(parentDirectory, $".{Path.GetFileName(targetDirectory)}.{Guid.NewGuid():N}.staging");
        Directory.CreateDirectory(stagingDirectory);

        try
        {
            var converter = new RawParquetConverter();
            var result = await converter.ConvertAsync(options.Storage.RawDirectory, stagingDirectory, token);
            AtomicDirectoryPublisher.Publish(stagingDirectory, targetDirectory);
            await logger.InfoAsync("parquet_conversion_completed", new
            {
                files = result.Files,
                partitions = result.Partitions,
                written = result.Written
            });
        }
        finally
        {
            if (Directory.Exists(stagingDirectory)) Directory.Delete(stagingDirectory, recursive: true);
        }
    }

}
