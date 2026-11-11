using System.Text.Json;

namespace Collector.Infrastructure;

public sealed class JsonLogger
{
    public Task InfoAsync(string message, object? data = null) => WriteAsync("info", message, data);
    public Task WarningAsync(string message, object? data = null) => WriteAsync("warning", message, data);
    public Task ErrorAsync(string message, object? data = null) => WriteAsync("error", message, data);

    private static Task WriteAsync(string level, string message, object? data)
    {
        Console.WriteLine(JsonSerializer.Serialize(new { ts = DateTimeOffset.UtcNow, level, msg = message, data }));
        return Task.CompletedTask;
    }
}
