using System.Text.Json;
using Collector.Domain;
using Collector.Infrastructure;

namespace Collector.Cleaning;

/// <summary>Reads raw JSONL files and appends valid normalized rows to the clean-event spool.</summary>
internal sealed class RawEventCleanIngestor
{
    public async Task IngestAsync(
        IEnumerable<string> inputFiles,
        CleanEventSpool spool,
        CancellationToken token)
    {
        foreach (var file in inputFiles)
        {
            await foreach (var line in GzipJsonlReader.ReadLinesAsync(file, token))
            {
                if (string.IsNullOrWhiteSpace(line)) continue;

                RawEvent item;
                try
                {
                    item = RawEventJson.ParseStoredLine(line);
                }
                catch (Exception ex) when (ex is JsonException
                                           or FormatException
                                           or InvalidOperationException
                                           or KeyNotFoundException)
                {
                    continue;
                }

                if (string.IsNullOrWhiteSpace(item.EventKey)) continue;
                await spool.AppendAsync(new CleanEventRow
                {
                    event_key = item.EventKey,
                    event_time = item.EventTime.ToUniversalTime(),
                    payload = item.Payload,
                    event_date = item.EventDate
                }, token);
            }
        }
    }
}
