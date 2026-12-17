using Parquet.Serialization;
using Collector.Domain;

namespace Collector.Infrastructure;

/// <summary>Общий доступ к очищенным событиям в Parquet-партициях.</summary>
public sealed class CleanEventParquetStore(string lakeDirectory)
{
    public string GetPartitionDirectory(EventDay day) =>
        Path.Combine(lakeDirectory, "clean", "events", $"event_date={day}");

    public string[] GetPartitionFiles(EventDay day)
    {
        var directory = GetPartitionDirectory(day);
        return Directory.Exists(directory) ? Directory.GetFiles(directory, "*.parquet") : [];
    }

    public async Task<IReadOnlyCollection<CleanEventRow>> ReadFileAsync(string path, CancellationToken token) =>
        (await ParquetSerializer.DeserializeAsync<CleanEventRow>(path, new ParquetSerializerOptions(), token)).ToArray();

    public async Task WritePartitionAsync(EventDay day, List<CleanEventRow> rows, CancellationToken token)
    {
        var directory = GetPartitionDirectory(day);
        Directory.CreateDirectory(directory);
        await AtomicParquetWriter.WriteAsync(rows, Path.Combine(directory, "events.parquet"), token);
    }

    public async Task WritePartitionShardAsync(EventDay day, int shard, List<CleanEventRow> rows, CancellationToken token)
    {
        var directory = GetPartitionDirectory(day);
        Directory.CreateDirectory(directory);
        await AtomicParquetWriter.WriteAsync(rows, Path.Combine(directory, $"events-{shard:D3}.parquet"), token);
    }
}
