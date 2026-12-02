namespace Collector.Configuration;

public sealed record CollectorOptions(
    string BaseUrl,
    string RawDirectory,
    string ParquetDirectory,
    string SchemaDirectory,
    HashSet<string> EventTypes,
    string UserAgent,
    int PollSeconds,
    int PublicationDelayMinutes,
    int MaxRetries,
    int MaxBackoffSeconds,
    int MetricsPort,
    double RawLimitGb,
    string BrokerBootstrap,
    string RegistryUrl,
    string Topic,
    string ReplayTopic,
    double ReplaySpeed,
    DateTime? HistoryFrom,
    DateTime? HistoryTo)
{
    public static CollectorOptions Load() => new(
        Get("COLLECTOR_BASE_URL", "https://data.gharchive.org"),
        Get("COLLECTOR_RAW_DIR", Path.Combine("data", "raw")),
        Get("COLLECTOR_PARQUET_DIR", Path.Combine("data", "duckdb", "parquet", "events")),
        Get("COLLECTOR_SCHEMA_DIR", "schemas"),
        Get("SOURCE_FILTER", "PullRequestEvent,IssuesEvent,IssueCommentEvent")
            .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .ToHashSet(StringComparer.Ordinal),
        Get("COLLECTOR_USER_AGENT", "hybrid-systems-collector/1.0"),
        GetInt("COLLECTOR_POLL_SECONDS", 300),
        GetInt("COLLECTOR_PUBLICATION_DELAY_MINUTES", 10),
        GetInt("COLLECTOR_MAX_RETRIES", 6),
        GetInt("COLLECTOR_MAX_BACKOFF_SECONDS", 300),
        GetInt("COLLECTOR_METRICS_PORT", 9101),
        GetDouble("COLLECTOR_RAW_LIMIT_GB", 20),
        Get("BROKER_BOOTSTRAP", "localhost:9092"),
        Get("REGISTRY_URL", "http://localhost:8081"),
        Get("COLLECTOR_TOPIC", "github-events"),
        Get("COLLECTOR_REPLAY_TOPIC", "github-events-replay"),
        GetDouble("COLLECTOR_REPLAY_SPEED", 10),
        GetDate("COLLECTOR_HISTORY_FROM"),
        GetDate("COLLECTOR_HISTORY_TO"));

    private static string Get(string name, string fallback) => Environment.GetEnvironmentVariable(name) ?? fallback;
    private static int GetInt(string name, int fallback) => int.TryParse(Environment.GetEnvironmentVariable(name), out var value) ? value : fallback;
    private static double GetDouble(string name, double fallback) => double.TryParse(Environment.GetEnvironmentVariable(name), System.Globalization.NumberStyles.Float, System.Globalization.CultureInfo.InvariantCulture, out var value) ? value : fallback;
    private static DateTime? GetDate(string name) => DateTime.TryParse(Environment.GetEnvironmentVariable(name), out var value) ? value.ToUniversalTime() : null;
}
