using Azure.Core;

namespace AdaskoTheBeAsT.Messaging.AzureEventHubs;

public sealed class AzureEventHubsPublisherOptions
{
    public string PublisherName { get; set; } = "azure-eventhubs";

    public string? ConnectionString { get; set; }

    public string? FullyQualifiedNamespace { get; set; }

    public string EventHubName { get; set; } = string.Empty;

    public string? ManagedIdentityClientId { get; set; }

    public TokenCredential? Credential { get; set; }

    public bool UseWebSockets { get; set; }
}
