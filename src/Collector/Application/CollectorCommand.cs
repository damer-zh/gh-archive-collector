namespace Collector.Application;

public enum CollectorCommandKind
{
    Record,
    Backfill,
    Produce,
    Replay,
    Sink,
    Aggregate,
    Quality,
    Pipeline,
    Stream,
    CheckSchema,
    ToParquet,
    CleanLocal,
    Unknown
}

public sealed record CollectorCommand(
    CollectorCommandKind Kind,
    string Name,
    IReadOnlyList<string> Arguments)
{
    public static CollectorCommand Parse(IReadOnlyList<string> args, string? configuredMode)
    {
        var name = args.Count > 0 ? args[0] : configuredMode ?? "record";
        var arguments = args.Skip(1).ToArray();
        var kind = name.ToLowerInvariant() switch
        {
            "record" => CollectorCommandKind.Record,
            "backfill" => CollectorCommandKind.Backfill,
            "produce" => CollectorCommandKind.Produce,
            "replay" => CollectorCommandKind.Replay,
            "sink" => CollectorCommandKind.Sink,
            "aggregate-csharp" => CollectorCommandKind.Aggregate,
            "quality-csharp" => CollectorCommandKind.Quality,
            "pipeline-csharp" => CollectorCommandKind.Pipeline,
            "stream-csharp" => CollectorCommandKind.Stream,
            "check-schema" => CollectorCommandKind.CheckSchema,
            "to-parquet" => CollectorCommandKind.ToParquet,
            "clean-local" => CollectorCommandKind.CleanLocal,
            _ => CollectorCommandKind.Unknown
        };

        return new CollectorCommand(kind, name, arguments);
    }
}
