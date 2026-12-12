using System.Diagnostics.CodeAnalysis;
using Azure.Core;
using Azure.Messaging.EventHubs.Consumer;

namespace AdaskoTheBeAsT.Messaging.AzureEventHubs;

public sealed class AzureEventHubsSourceOptions
{
    public string SourceName { get; set; } = "azure-eventhubs";

    public string? ConnectionString { get; set; }

    public string? FullyQualifiedNamespace { get; set; }

    public string EventHubName { get; set; } = string.Empty;

    public string ConsumerGroup { get; set; } = EventHubConsumerClient.DefaultConsumerGroupName;

    public string? CheckpointStorageConnectionString { get; set; }

    [SuppressMessage(
        "Design",
        "CA1056:URI-like properties should not be strings",
        Justification = "Configuration binding uses string URLs.")]
    [SuppressMessage(
        "Major Code Smell",
        "S3996:URI properties should not be strings",
        Justification = "Configuration binding uses string URLs.")]
    public string? CheckpointBlobContainerUri { get; set; }

    public string CheckpointBlobContainerName { get; set; } = "messaging-eventhubs-checkpoints";

    public bool CreateCheckpointContainerIfMissing { get; set; }

    public string? DeadLetterEventHubName { get; set; }

    public string? DeadLetterConnectionString { get; set; }

    public string? ManagedIdentityClientId { get; set; }

    public TokenCredential? Credential { get; set; }

    public bool UseWebSockets { get; set; }

    public int PrefetchCount { get; set; } = 32;
}
