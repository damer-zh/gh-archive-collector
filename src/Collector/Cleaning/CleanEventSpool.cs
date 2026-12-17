using System.Text.Json;
using Collector.Domain;
using Collector.Infrastructure;

namespace Collector.Cleaning;

/// <summary>Stages clean rows on disk and deduplicates them one shard at a time.</summary>
internal sealed class CleanEventSpool : IAsyncDisposable
{
    private const int ShardCount = 64;
    private readonly string _directory;
    private readonly Dictionary<int, StreamWriter> _writers = [];
    private bool _writingCompleted;

    public CleanEventSpool(string directory)
    {
        _directory = directory;
        Directory.CreateDirectory(directory);
    }

    public async Task AppendAsync(CleanEventRow row, CancellationToken token)
    {
        if (_writingCompleted)
            throw new InvalidOperationException("Временная запись событий уже завершена.");
        var shard = GetShard(row.event_key);
        if (!_writers.TryGetValue(shard, out var writer))
        {
            var path = Path.Combine(_directory, $"events-{shard:D3}.jsonl");
            writer = new StreamWriter(new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.None));
            _writers.Add(shard, writer);
        }

        token.ThrowIfCancellationRequested();
        await writer.WriteLineAsync(JsonSerializer.Serialize(row));
    }

    public async Task CompleteWritingAsync(CancellationToken token)
    {
        if (_writingCompleted) return;
        try
        {
            foreach (var writer in _writers.Values)
                await writer.FlushAsync(token);
        }
        finally
        {
            await DisposeWritersAsync();
            _writingCompleted = true;
        }
    }

    public async Task<int> WriteLatestEventsAsync(CleanEventParquetStore store, CancellationToken token)
    {
        if (!_writingCompleted)
            throw new InvalidOperationException("Временная запись событий ещё не завершена.");

        var uniqueEvents = 0;
        for (var shard = 0; shard < ShardCount; shard++)
        {
            token.ThrowIfCancellationRequested();
            var path = Path.Combine(_directory, $"events-{shard:D3}.jsonl");
            if (!File.Exists(path)) continue;

            var latest = new Dictionary<string, CleanEventRow>(StringComparer.Ordinal);
            using var reader = new StreamReader(path);
            while (await reader.ReadLineAsync(token) is { } line)
            {
                token.ThrowIfCancellationRequested();
                var row = JsonSerializer.Deserialize<CleanEventRow>(line)
                          ?? throw new InvalidDataException($"Не удалось прочитать временное событие: {path}");
                if (!latest.TryGetValue(row.event_key, out var old) || row.event_time > old.event_time)
                    latest[row.event_key] = row;
            }

            foreach (var group in latest.Values.GroupBy(e => e.event_date).OrderBy(g => g.Key))
            {
                await store.WritePartitionShardAsync(
                    new EventDay(DateOnly.FromDateTime(group.Key)), shard, group.ToList(), token);
            }

            uniqueEvents += latest.Count;
        }

        return uniqueEvents;
    }

    public async ValueTask DisposeAsync() => await DisposeWritersAsync();

    private async Task DisposeWritersAsync()
    {
        foreach (var writer in _writers.Values)
            await writer.DisposeAsync();
        _writers.Clear();
    }

    private static int GetShard(string eventKey)
    {
        // String.GetHashCode is randomized per process; keep shard assignment stable across runs.
        uint hash = 2166136261;
        unchecked
        {
            foreach (var character in eventKey)
            {
                hash ^= character;
                hash *= 16777619;
            }
        }

        return (int)(hash % ShardCount);
    }
}
