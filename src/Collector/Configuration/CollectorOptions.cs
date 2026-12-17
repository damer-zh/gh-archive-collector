namespace Collector.Configuration;

public sealed record CollectorOptions(
    SourceOptions Source,
    StorageOptions Storage,
    KafkaOptions Kafka,
    RuntimeOptions Runtime)
{
    public static CollectorOptions Load()
    {
        var options = new CollectorOptions(
            new SourceOptions(
                Get("COLLECTOR_BASE_URL", "https://data.gharchive.org"),
                Get("SOURCE_FILTER", "PullRequestEvent,IssuesEvent,IssueCommentEvent")
                    .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
                    .ToHashSet(StringComparer.Ordinal),
                Get("COLLECTOR_USER_AGENT", "hybrid-systems-collector/1.0"),
                GetInt("COLLECTOR_POLL_SECONDS", 300),
                GetInt("COLLECTOR_PUBLICATION_DELAY_MINUTES", 10),
                GetInt("COLLECTOR_MAX_RETRIES", 6),
                GetInt("COLLECTOR_MAX_BACKOFF_SECONDS", 300),
                GetDouble("COLLECTOR_REPLAY_SPEED", 10),
                GetDate("COLLECTOR_HISTORY_FROM"),
                GetDate("COLLECTOR_HISTORY_TO")),
            new StorageOptions(
                Get("COLLECTOR_RAW_DIR", Path.Combine("data", "raw")),
                Get("COLLECTOR_PARQUET_DIR", Path.Combine("data", "duckdb", "parquet", "events")),
                Get("COLLECTOR_SCHEMA_DIR", "schemas"),
                GetDouble("COLLECTOR_RAW_LIMIT_GB", 20)),
            new KafkaOptions(
                Get("BROKER_BOOTSTRAP", "localhost:9092"),
                Get("REGISTRY_URL", "http://localhost:8081"),
                Get("COLLECTOR_TOPIC", "github-events"),
                Get("COLLECTOR_REPLAY_TOPIC", "github-events-replay")),
            new RuntimeOptions(GetInt("COLLECTOR_METRICS_PORT", 9101)));

        options.Validate();
        return options;
    }

    public void Validate()
    {
        Source.Validate();
        Storage.Validate();
        Kafka.Validate();
        Runtime.Validate();
    }

    private static string Get(string name, string fallback) => Environment.GetEnvironmentVariable(name) ?? fallback;

    private static int GetInt(string name, int fallback)
    {
        var raw = Environment.GetEnvironmentVariable(name);
        if (string.IsNullOrWhiteSpace(raw)) return fallback;
        return int.TryParse(raw, System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out var value)
            ? value
            : throw new ArgumentException($"{name} должно быть целым числом.");
    }

    private static double GetDouble(string name, double fallback)
    {
        var raw = Environment.GetEnvironmentVariable(name);
        if (string.IsNullOrWhiteSpace(raw)) return fallback;
        return double.TryParse(raw, System.Globalization.NumberStyles.Float, System.Globalization.CultureInfo.InvariantCulture, out var value)
            ? value
            : throw new ArgumentException($"{name} должно быть числом с точкой в качестве десятичного разделителя.");
    }

    private static DateTime? GetDate(string name)
    {
        var raw = Environment.GetEnvironmentVariable(name);
        if (string.IsNullOrWhiteSpace(raw)) return null;
        return DateTime.TryParse(raw, System.Globalization.CultureInfo.InvariantCulture,
                   System.Globalization.DateTimeStyles.AssumeUniversal | System.Globalization.DateTimeStyles.AdjustToUniversal, out var value)
            ? value
            : throw new ArgumentException($"{name} должен содержать дату/время в формате ISO 8601 UTC.");
    }
}
