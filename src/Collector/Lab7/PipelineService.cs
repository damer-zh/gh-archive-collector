using Collector.Configuration;
using Collector.Infrastructure;
using Collector.Lab3;

namespace Collector.Lab7;

/// <summary>Локальный C#-оркестратор эквивалентен последовательности Dagster assets.</summary>
public sealed class PipelineService(CollectorOptions options, JsonLogger logger)
{
    public async Task RunAsync(IReadOnlyList<string> days, CancellationToken token)
    {
        if (days.Count == 0) throw new ArgumentException("Укажите хотя бы одну дату YYYY-MM-DD.");
        await new LocalCleanService(options, logger).RunAsync(token);
        foreach (var day in days.OrderBy(x => x))
        {
            await new QualityService(logger).RunAsync(day, token);
            await new BatchAggregationService(logger).RunAsync(day, token);
        }
        await logger.InfoAsync("csharp_pipeline_completed", new { days });
    }
}
