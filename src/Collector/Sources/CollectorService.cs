using Collector.Configuration;
using Collector.Infrastructure;
using Collector.Storage;

namespace Collector.Sources;

public sealed class CollectorService(CollectorOptions options, JsonLogger logger)
{
    public async Task RunAsync(string mode, CancellationToken token)
    {
        using var httpClient = new HttpClient { Timeout = TimeSpan.FromMinutes(10) };
        httpClient.DefaultRequestHeaders.UserAgent.ParseAdd(options.Source.UserAgent);

        var metrics = new MetricsServer(options.Runtime.MetricsPort, mode);
        using var metricsCts = CancellationTokenSource.CreateLinkedTokenSource(token);
        var metricsTask = metrics.RunAsync(metricsCts.Token);

        try
        {
            var http = new RetryingHttpClient(httpClient, logger, options.Source.MaxRetries, options.Source.MaxBackoffSeconds);
            var source = new GhArchiveSource(options, http, logger, metrics);
            var store = new RawEventStore(options, metrics, logger);
            var processor = new HourProcessor(options, logger);
            await using var publisher = mode.Equals("produce", StringComparison.OrdinalIgnoreCase)
                ? new KafkaAvroPublisher(options, Path.Combine(options.Storage.SchemaDirectory, "event.v2.avsc"))
                : null;

            await logger.InfoAsync("collector_started", new { mode });

            if (mode.Equals("backfill", StringComparison.OrdinalIgnoreCase))
            {
                var backfill = new BackfillCollector(options, processor, source, store, metrics, publisher);
                await backfill.RunAsync(token);
            }
            else
            {
                var stream = new StreamCollector(options, processor, source, store, metrics, publisher);
                await stream.RunAsync(token);
            }
        }
        finally
        {
            metricsCts.Cancel();
            await metricsTask;
        }
    }

}
