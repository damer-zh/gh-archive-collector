using Collector.Application;
using Collector.Configuration;
using Collector.Infrastructure;

var command = CollectorCommand.Parse(args, Environment.GetEnvironmentVariable("COLLECTOR_MODE"));
var logger = new JsonLogger();

try
{
    var options = CollectorOptions.Load();
    await new CollectorCommandRunner(options, logger).RunAsync(command, CancellationToken.None);
}
catch (Exception ex)
{
    await logger.ErrorAsync("application_failed", new { command = command.Name, error = ex.Message, exception = ex.GetType().Name });
    Environment.ExitCode = 1;
}
