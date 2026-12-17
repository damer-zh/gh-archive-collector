using Collector.Configuration;
using Collector.Infrastructure;
using Collector.Storage;

namespace Collector.Sources;

/// <summary>Schedules closed archive hours and persists progress for the live stream.</summary>
internal sealed class StreamCollector(
    CollectorOptions options,
    HourProcessor processor,
    GhArchiveSource source,
    RawEventStore store,
    MetricsServer metrics,
    KafkaAvroPublisher? publisher)
{
    public async Task RunAsync(CancellationToken token)
    {
        var cursor = new CursorStore(options.Storage.RawDirectory);
        var now = DateTime.UtcNow;
        var next = await cursor.ReadAsync(token)
            ?? new DateTime(now.Year, now.Month, now.Day, now.Hour, 0, 0, DateTimeKind.Utc).AddHours(-1);

        while (!token.IsCancellationRequested)
        {
            var closed = DateTime.UtcNow.AddHours(-1).AddMinutes(-options.Source.PublicationDelayMinutes);
            if (next <= closed)
            {
                await processor.ProcessAsync(next, "stream", source, store, metrics, publisher, options.Kafka.Topic, token);
                await cursor.WriteAsync(next, token);
                next = next.AddHours(1);
            }
            else
            {
                await Task.Delay(TimeSpan.FromSeconds(options.Source.PollSeconds), token);
            }
        }
    }
}

file sealed class CursorStore(string rawDirectory)
{
    private string Path => System.IO.Path.Combine(rawDirectory, "state", "cursor.txt");

    public async Task<DateTime?> ReadAsync(CancellationToken token)
    {
        var path = File.Exists(Path) ? Path : System.IO.Path.Combine(rawDirectory, "stream", "cursor.txt");
        if (!File.Exists(path)) return null;

        var text = await File.ReadAllTextAsync(path, token);
        return DateTime.TryParse(
            text,
            System.Globalization.CultureInfo.InvariantCulture,
            System.Globalization.DateTimeStyles.RoundtripKind,
            out var date)
            ? date.ToUniversalTime().AddHours(1)
            : null;
    }

    public Task WriteAsync(DateTime value, CancellationToken token)
    {
        Directory.CreateDirectory(System.IO.Path.GetDirectoryName(Path)!);
        return WriteAtomicallyAsync(value, token);
    }

    private async Task WriteAtomicallyAsync(DateTime value, CancellationToken token)
    {
        var temporary = Path + ".tmp";
        try
        {
            await File.WriteAllTextAsync(temporary, value.ToString("O"), token);
            File.Move(temporary, Path, true);
        }
        catch
        {
            try { File.Delete(temporary); }
            catch (IOException) { }
            catch (UnauthorizedAccessException) { }
            throw;
        }
    }
}
