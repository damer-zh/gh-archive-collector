using Collector.Configuration;
using Collector.Infrastructure;
using Collector.Lab2;
using Collector.Lab3;
using Collector.Lab6;
using Collector.Lab7;
using Collector.Lab8;
using Collector.Sources;

var options = CollectorOptions.Load();
var command = args.FirstOrDefault() ?? Environment.GetEnvironmentVariable("COLLECTOR_MODE") ?? "record";
var commandArguments = args.Skip(1).ToArray();
var logger = new JsonLogger();

try
{
    switch (command.ToLowerInvariant())
    {
        case "record":
        case "backfill":
        case "produce":
            await new CollectorService(options, logger).RunAsync(command, CancellationToken.None);
            break;
        case "replay":
            await new CollectorService(options, logger).ReplayAsync(CancellationToken.None);
            break;
        case "sink":
            await new KafkaSinkService(options, logger).RunAsync(CancellationToken.None);
            break;
        case "aggregate-csharp":
            await new BatchAggregationService(logger).RunAsync(commandArguments.FirstOrDefault() ?? throw new ArgumentException("Укажите дату YYYY-MM-DD."), CancellationToken.None);
            break;
        case "quality-csharp":
            await new QualityService(logger).RunAsync(commandArguments.FirstOrDefault() ?? throw new ArgumentException("Укажите дату YYYY-MM-DD."), CancellationToken.None);
            break;
        case "pipeline-csharp":
            await new PipelineService(options, logger).RunAsync(commandArguments, CancellationToken.None);
            break;
        case "stream-csharp":
            await new StreamingAggregationService(options).RunAsync(CancellationToken.None);
            break;
        case "check-schema":
            await new SchemaCheckService(options, logger).RunAsync(CancellationToken.None);
            break;
        case "to-parquet":
            await new ParquetConversionService(options, logger).RunAsync(CancellationToken.None);
            break;
        case "clean-local":
            await new LocalCleanService(options, logger).RunAsync(CancellationToken.None);
            break;
        default:
            throw new ArgumentException("Команды: record, backfill, produce, replay, sink, aggregate-csharp, quality-csharp, pipeline-csharp, stream-csharp, check-schema, to-parquet, clean-local.");
    }
}
catch (Exception ex)
{
    await logger.ErrorAsync("application_failed", new { command, error = ex.Message, exception = ex.GetType().Name });
    Environment.ExitCode = 1;
}
