using System.IO.Compression;
using System.Runtime.CompilerServices;

namespace Collector.Infrastructure;

public static class GzipJsonlReader
{
    public static async IAsyncEnumerable<string> ReadLinesAsync(
        string path,
        [EnumeratorCancellation] CancellationToken token = default)
    {
        await using var input = File.OpenRead(path);
        await using var gzip = new GZipStream(input, CompressionMode.Decompress);
        using var reader = new StreamReader(gzip);

        while (await reader.ReadLineAsync(token) is { } line)
            yield return line;
    }
}
