using Azure.Core;

namespace AdaskoTheBeAsT.Messaging.AzureServiceBus;

public sealed class AzureServiceBusPublisherOptions
{
    public string PublisherName { get; set; } = "azure-servicebus";

    public string? FullyQualifiedNamespace { get; set; }

    public string TopicOrQueueName { get; set; } = string.Empty;

    public string? ConnectionString { get; set; }

    public string? ManagedIdentityClientId { get; set; }

    public TokenCredential? Credential { get; set; }
}
