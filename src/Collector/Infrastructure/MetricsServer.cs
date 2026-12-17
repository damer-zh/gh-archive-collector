using System.Net;
using System.Text;

namespace Collector.Infrastructure;

public sealed class MetricsServer(int port, string mode)
{
    public long Events { get; set; }
    public long Errors { get; set; }
    public DateTimeOffset? LastSuccess { get; set; }

    public async Task RunAsync(CancellationToken token)
    {
        using var listener = new HttpListener();
        try
        {
            listener.Prefixes.Add($"http://*:{port}/");
            listener.Start();
            while (!token.IsCancellationRequested)
            {
                var context = await listener.GetContextAsync().WaitAsync(token);
                var body = $"collector_events_total{{mode=\"{mode}\"}} {Events}\ncollector_errors_total{{mode=\"{mode}\"}} {Errors}\ncollector_last_success_timestamp_seconds {(LastSuccess?.ToUnixTimeSeconds() ?? 0)}\n";
                var bytes = Encoding.UTF8.GetBytes(body);
                try
                {
                    context.Response.ContentType = "text/plain; version=0.0.4";
                    context.Response.ContentLength64 = bytes.Length;
                    await context.Response.OutputStream.WriteAsync(bytes, token);
                }
                catch (HttpListenerException)
                {
                    Errors++;
                }
                finally
                {
                    try { context.Response.Close(); }
                    catch (HttpListenerException) { Errors++; }
                }
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested) { }
        catch (HttpListenerException ex)
        {
            Errors++;
            Console.Error.WriteLine($"Metrics server unavailable on port {port}: {ex.Message}");
        }
    }
}
