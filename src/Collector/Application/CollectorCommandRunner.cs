using Collector.Analytics;
using Collector.Cleaning;
using Collector.Configuration;
using Collector.Domain;
using Collector.DataPreparation;
using Collector.Infrastructure;
using Collector.Kafka;
using Collector.Sources;
using Collector.Streaming;

namespace Collector.Application;

public sealed class CollectorCommandRunner(CollectorOptions options, JsonLogger logger)
{
    public async Task RunAsync(CollectorCommand command, CancellationToken token)
    {
        switch (command.Kind)
        {
            case CollectorCommandKind.Record:
            case CollectorCommandKind.Backfill:
            case CollectorCommandKind.Produce:
                await new CollectorService(options, logger).RunAsync(command.Name, token);
                break;
            case CollectorCommandKind.Replay:
                await new ReplayService(options).RunAsync(token);
                break;
            case CollectorCommandKind.Sink:
                await new KafkaSinkService(options, logger).RunAsync(token);
                break;
            case CollectorCommandKind.Aggregate:
                await new BatchAggregationService(options, logger).RunAsync(RequiredDateArgument(command), token);
                break;
            case CollectorCommandKind.Quality:
                await new QualityService(options, logger).RunAsync(RequiredDateArgument(command), token);
                break;
            case CollectorCommandKind.Pipeline:
                await new PipelineService(options, logger).RunAsync(command.Arguments, token);
                break;
            case CollectorCommandKind.Stream:
                await new StreamingAggregationService(options).RunAsync(token);
                break;
            case CollectorCommandKind.CheckSchema:
                await new SchemaCheckService(options, logger).RunAsync(token);
                break;
            case CollectorCommandKind.ToParquet:
                await new ParquetConversionService(options, logger).RunAsync(token);
                break;
            case CollectorCommandKind.CleanLocal:
                await new LocalCleanService(options, logger).RunAsync(token);
                break;
            default:
                throw new ArgumentException("Команды: record, backfill, produce, replay, sink, aggregate-csharp, quality-csharp, pipeline-csharp, stream-csharp, check-schema, to-parquet, clean-local.");
        }
    }

    private static EventDay RequiredDateArgument(CollectorCommand command) =>
        EventDay.Parse(command.Arguments.FirstOrDefault() ?? throw new ArgumentException("Укажите дату YYYY-MM-DD."));
}
