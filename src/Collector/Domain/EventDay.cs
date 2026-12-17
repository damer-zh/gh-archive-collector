using System.Globalization;

namespace Collector.Domain;

/// <summary>Календарный день события в UTC и в формате партиции YYYY-MM-DD.</summary>
public readonly record struct EventDay(DateOnly Value)
{
    public static EventDay Parse(string value)
    {
        if (DateOnly.TryParseExact(value, "yyyy-MM-dd", CultureInfo.InvariantCulture, DateTimeStyles.None, out var day))
            return new EventDay(day);

        throw new ArgumentException("Дата должна быть в формате YYYY-MM-DD.", nameof(value));
    }

    public DateTime AtMidnight() => Value.ToDateTime(TimeOnly.MinValue);

    public override string ToString() => Value.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
}
