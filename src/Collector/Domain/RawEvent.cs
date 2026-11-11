namespace Collector.Domain;

public sealed record RawEvent(string EventKey, DateTimeOffset EventTime, string Payload)
{
    public DateTime EventDate => EventTime.UtcDateTime.Date;
}
