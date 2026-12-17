using System.Text.Json;

namespace Collector.Streaming;

internal sealed class StreamCheckpointStore(string path)
{
    public async Task<StreamingWindowState> LoadAsync(CancellationToken token)
    {
        if (!File.Exists(path)) return new StreamingWindowState();
        await using var input = File.OpenRead(path);
        return await JsonSerializer.DeserializeAsync<StreamingWindowState>(input, cancellationToken: token)
               ?? new StreamingWindowState();
    }

    public async Task SaveAsync(StreamingWindowState state, CancellationToken token)
    {
        var fullPath = Path.GetFullPath(path);
        var directory = Path.GetDirectoryName(fullPath)!;
        Directory.CreateDirectory(directory);
        var temporaryPath = Path.Combine(directory, $".{Path.GetFileName(fullPath)}.{Guid.NewGuid():N}.tmp");
        try
        {
            await using (var output = new FileStream(temporaryPath, FileMode.CreateNew, FileAccess.Write, FileShare.None, 4096, useAsync: true))
            {
                await JsonSerializer.SerializeAsync(output, state, cancellationToken: token);
                await output.FlushAsync(token);
            }

            File.Move(temporaryPath, fullPath, overwrite: true);
        }
        finally
        {
            if (File.Exists(temporaryPath)) File.Delete(temporaryPath);
        }
    }
}
