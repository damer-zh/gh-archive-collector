namespace Collector.Infrastructure;

/// <summary>Общая схема очищенного события в Parquet, используемая несколькими этапами.</summary>
public sealed class CleanEventRow
{
    public string event_key { get; set; } = "";
    public DateTimeOffset event_time { get; set; }
    public string payload { get; set; } = "";
    public DateTime event_date { get; set; }
}
