using System;
using Azure.Core;

namespace AdaskoTheBeAsT.Messaging.AzureStorageQueue;

public sealed class AzureStorageQueuePublisherOptions
{
    public string PublisherName { get; set; } = "azure-storage-queue";

    public string? QueueUri { get; set; }

    public string? ConnectionString { get; set; }

    public string? QueueName { get; set; }

    public string? ManagedIdentityClientId { get; set; }

    public TokenCredential? Credential { get; set; }

    /// <summary>
    /// Optional time-to-live for published messages (null uses Azure Storage Queue default 7 days).
    /// </summary>
    public TimeSpan? TimeToLive { get; set; }

    /// <summary>
    /// When <see langword="true" />, Base64-encodes the raw payload bytes before sending to Azure Storage Queue.
    /// </summary>
    public bool Base64EncodePayload { get; set; }
}
