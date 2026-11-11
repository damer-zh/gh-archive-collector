using Collector.Configuration;
using Collector.Infrastructure;
using Collector.Lab2;
using Collector.Lab3;
using Collector.Sources;

var options = CollectorOptions.Load();
var command = args.FirstOrDefault() ?? Environment.GetEnvironmentVariable("COLLECTOR_MODE") ?? "record";
var logger = new JsonLogger();

try
{
    switch (command.ToLowerInvariant())
    {
        case "record":
        case "backfill":
            await new CollectorService(options, logger).RunAsync(command, CancellationToken.None);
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
            throw new ArgumentException("Команда: record, backfill, check-schema, to-parquet или clean-local.");
    }
}
catch (Exception ex)
{
    await logger.ErrorAsync("application_failed", new { command, error = ex.Message, exception = ex.GetType().Name });
    Environment.ExitCode = 1;
}
