namespace Collector.Configuration;

public sealed record KafkaOptions(
    string BrokerBootstrap,
    string RegistryUrl,
    string Topic,
    string ReplayTopic)
{
    public void Validate()
    {
        if (!Uri.TryCreate(RegistryUrl, UriKind.Absolute, out var registryUri) ||
            (registryUri.Scheme != Uri.UriSchemeHttp && registryUri.Scheme != Uri.UriSchemeHttps))
            throw new ArgumentException("REGISTRY_URL должен быть абсолютным HTTP(S) URL.");
    }
}
