using System.Buffers.Binary;
using System.Net.Http.Json;
using System.Text.Json;
using Avro;
using Avro.Generic;
using Avro.IO;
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
    private int? schemaId;

    public KafkaAvroPublisher(CollectorOptions options, string schemaPath)
    {
        this.options = options;
        schemaJson = File.ReadAllText(schemaPath);
        schema = (RecordSchema)Schema.Parse(schemaJson);
        producer = new ProducerBuilder<string, byte[]>(new ProducerConfig { BootstrapServers = options.BrokerBootstrap, Acks = Acks.All, MessageTimeoutMs = 5000 }).Build();
        registry = new HttpClient { BaseAddress = new Uri(options.RegistryUrl.TrimEnd('/') + "/") };
    }

    public async Task PublishAsync(RawEvent item, string topic, CancellationToken token)
    {
        var id = await GetSchemaIdAsync(topic + "-value", token);
        var payload = new GenericRecord(schema);
        payload.Add("event_key", item.EventKey);
        payload.Add("event_time", item.EventTime.UtcDateTime);
        payload.Add("payload", item.Payload);
        payload.Add("source", "gharchive");
        using var body = new MemoryStream();
        body.WriteByte(0);
        Span<byte> idBytes = stackalloc byte[4];
        BinaryPrimitives.WriteInt32BigEndian(idBytes, id);
        body.Write(idBytes);
        new GenericDatumWriter<GenericRecord>(schema).Write(payload, new BinaryEncoder(body));
        await producer.ProduceAsync(topic, new Message<string, byte[]> { Key = item.EventKey, Value = body.ToArray() }, token);
    }

    private async Task<int> GetSchemaIdAsync(string subject, CancellationToken token)
    {
        if (schemaId is not null) return schemaId.Value;
        using var response = await registry.GetAsync($"subjects/{Uri.EscapeDataString(subject)}/versions/latest", token);
        response.EnsureSuccessStatusCode();
        var json = await response.Content.ReadFromJsonAsync<JsonElement>(cancellationToken: token);
        var registeredSchema = json.GetProperty("schema").GetString();
        if (!System.Text.Json.Nodes.JsonNode.DeepEquals(System.Text.Json.Nodes.JsonNode.Parse(schemaJson), System.Text.Json.Nodes.JsonNode.Parse(registeredSchema!)))
            throw new InvalidOperationException($"Registry schema for {subject} differs from the local writer schema.");
        schemaId = json.GetProperty("id").GetInt32();
        return schemaId.Value;
    }

    public ValueTask DisposeAsync()
    {
        producer.Flush(TimeSpan.FromSeconds(10));
        producer.Dispose();
        registry.Dispose();
        return ValueTask.CompletedTask;
    }
}
