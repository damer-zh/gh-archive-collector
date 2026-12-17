using Collector.Configuration;
using Collector.Infrastructure;
using Collector.Cleaning;
using Collector.Domain;

namespace Collector.Analytics;

/// <summary>Локальный C#-оркестратор эквивалентен последовательности Dagster assets.</summary>
public sealed class PipelineService(CollectorOptions options, JsonLogger logger)
{
    public async Task RunAsync(IReadOnlyList<string> days, CancellationToken token)
    {
        if (days.Count == 0) throw new ArgumentException("Укажите хотя бы одну дату YYYY-MM-DD.");

        var parsedDays = days.Select(EventDay.Parse).OrderBy(x => x.Value).ToArray();
        var normalizedDays = parsedDays.Select(x => x.ToString()).ToArray();
        await new LocalCleanService(options, logger).RunAsync(token);
        var quality = new QualityService(options, logger);
        var aggregation = new BatchAggregationService(options, logger);
        foreach (var day in parsedDays)
        {
            await quality.RunAsync(day, token);
            await aggregation.RunAsync(day, token);
        }
        await logger.InfoAsync("csharp_pipeline_completed", new { days = normalizedDays });
    }
}
