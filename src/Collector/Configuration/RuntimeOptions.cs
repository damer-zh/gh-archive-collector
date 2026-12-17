namespace Collector.Configuration;

public sealed record RuntimeOptions(int MetricsPort)
{
    public void Validate()
    {
        if (MetricsPort is < 1 or > 65535) throw new ArgumentOutOfRangeException(nameof(MetricsPort), "COLLECTOR_METRICS_PORT должен быть в диапазоне 1–65535.");
    }
}
