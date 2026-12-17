using Parquet.Serialization;

namespace Collector.Infrastructure;

/// <summary>Publishes a completed Parquet file only after serialization succeeds.</summary>
public static class AtomicParquetWriter
{
    public static async Task WriteAsync<T>(
        IEnumerable<T> rows,
        string path,
        CancellationToken token)
    {
        var fullPath = Path.GetFullPath(path);
        var directory = Path.GetDirectoryName(fullPath)!;
        Directory.CreateDirectory(directory);
        var temporaryPath = Path.Combine(directory, $".{Path.GetFileName(fullPath)}.{Guid.NewGuid():N}.tmp");

        try
        {
            await ParquetSerializer.SerializeAsync(rows, temporaryPath, new ParquetSerializerOptions(), token);
            File.Move(temporaryPath, fullPath, overwrite: true);
        }
        finally
        {
            if (File.Exists(temporaryPath)) File.Delete(temporaryPath);
        }
    }
}
