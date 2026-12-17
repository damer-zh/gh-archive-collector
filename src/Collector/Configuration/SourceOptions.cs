namespace Collector.Configuration;

public sealed record SourceOptions(
    string BaseUrl,
    HashSet<string> EventTypes,
    string UserAgent,
    int PollSeconds,
    int PublicationDelayMinutes,
    int MaxRetries,
    int MaxBackoffSeconds,
    double ReplaySpeed,
    DateTime? HistoryFrom,
    DateTime? HistoryTo)
{
    public void Validate()
    {
        if (!Uri.TryCreate(BaseUrl, UriKind.Absolute, out var baseUri) ||
            (baseUri.Scheme != Uri.UriSchemeHttp && baseUri.Scheme != Uri.UriSchemeHttps))
            throw new ArgumentException("COLLECTOR_BASE_URL должен быть абсолютным HTTP(S) URL.");
        if (PollSeconds <= 0) throw new ArgumentOutOfRangeException(nameof(PollSeconds), "COLLECTOR_POLL_SECONDS должен быть больше нуля.");
        if (PublicationDelayMinutes < 0) throw new ArgumentOutOfRangeException(nameof(PublicationDelayMinutes), "COLLECTOR_PUBLICATION_DELAY_MINUTES не может быть отрицательным.");
        if (MaxRetries < 1) throw new ArgumentOutOfRangeException(nameof(MaxRetries), "COLLECTOR_MAX_RETRIES должен быть не меньше 1.");
        if (MaxBackoffSeconds < 1) throw new ArgumentOutOfRangeException(nameof(MaxBackoffSeconds), "COLLECTOR_MAX_BACKOFF_SECONDS должен быть больше нуля.");
        if (!double.IsFinite(ReplaySpeed) || ReplaySpeed <= 0) throw new ArgumentOutOfRangeException(nameof(ReplaySpeed), "COLLECTOR_REPLAY_SPEED должен быть конечным числом больше нуля.");
        if (HistoryFrom.HasValue != HistoryTo.HasValue)
            throw new ArgumentException("COLLECTOR_HISTORY_FROM и COLLECTOR_HISTORY_TO нужно задавать вместе.");
        if (HistoryFrom.HasValue && HistoryFrom.Value >= HistoryTo!.Value)
            throw new ArgumentException("COLLECTOR_HISTORY_TO должен быть позже COLLECTOR_HISTORY_FROM.");
    }
}
