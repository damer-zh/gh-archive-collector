using System.Net.Http.Json;
using System.Text.Json;
using Avro;
using Confluent.Kafka;
using Collector.Configuration;
using Collector.Domain;

namespace Collector.Infrastructure;

public sealed class KafkaAvroPublisher : IAsyncDisposable
{
    private readonly IProducer<string, byte[]> producer;
    private readonly HttpClient registry;
    private readonly RecordSchema schema;
    private readonly CollectorOptions options;
    private readonly string schemaJson;
    private readonly Dictionary<string, int> schemaIds = new(StringComparer.Ordinal);

    public KafkaAvroPublisher(CollectorOptions options, string schemaPath)
    {
        this.options = options;
        schemaJson = File.ReadAllText(schemaPath);
        schema = (RecordSchema)Schema.Parse(schemaJson);
        producer = new ProducerBuilder<string, byte[]>(new ProducerConfig { BootstrapServers = options.Kafka.BrokerBootstrap, Acks = Acks.All, MessageTimeoutMs = 5000 }).Build();
        registry = new HttpClient { BaseAddress = new Uri(options.Kafka.RegistryUrl.TrimEnd('/') + "/") };
    }

    public async Task PublishAsync(RawEvent item, string topic, CancellationToken token)
    {
        var id = await GetSchemaIdAsync(topic + "-value", token);
        var bytes = KafkaAvroCodec.Encode(item, schema, id);
        await producer.ProduceAsync(topic, new Message<string, byte[]> { Key = item.EventKey, Value = bytes }, token);
    }

    private async Task<int> GetSchemaIdAsync(string subject, CancellationToken token)
    {
        if (schemaIds.TryGetValue(subject, out var cachedId)) return cachedId;
        using var response = await registry.GetAsync($"subjects/{Uri.EscapeDataString(subject)}/versions/latest", token);
        response.EnsureSuccessStatusCode();
        var json = await response.Content.ReadFromJsonAsync<JsonElement>(cancellationToken: token);
        var registeredSchema = json.GetProperty("schema").GetString();
        if (!System.Text.Json.Nodes.JsonNode.DeepEquals(System.Text.Json.Nodes.JsonNode.Parse(schemaJson), System.Text.Json.Nodes.JsonNode.Parse(registeredSchema!)))
            throw new InvalidOperationException($"Registry schema for {subject} differs from the local writer schema.");
        var schemaId = json.GetProperty("id").GetInt32();
        schemaIds[subject] = schemaId;
        return schemaId;
    }

    public ValueTask DisposeAsync()
    {
        try
        {
            producer.Flush(TimeSpan.FromSeconds(10));
        }
        finally
        {
            try
            {
                producer.Dispose();
            }
            finally
            {
                registry.Dispose();
            }
        }
        return ValueTask.CompletedTask;
    }
}
