using System;
using Azure.Core;

namespace AdaskoTheBeAsT.Messaging.AzureStorageQueue;

public sealed class AzureStorageQueueSourceOptions
{
    public string SourceName { get; set; } = "azure-storage-queue";

    public string? QueueUri { get; set; }

    public string? DeadLetterQueueUri { get; set; }

    public string? ConnectionString { get; set; }

    public string? QueueName { get; set; }

    public string? DeadLetterQueueName { get; set; }

    public string? ManagedIdentityClientId { get; set; }

    public TokenCredential? Credential { get; set; }

    public TimeSpan VisibilityTimeout { get; set; } = TimeSpan.FromSeconds(60);

    public TimeSpan RenewInterval { get; set; } = TimeSpan.FromSeconds(20);

    /// <summary>
    /// When <see langword="true" />, Base64-decodes incoming Storage Queue message text into raw payload bytes.
    /// </summary>
    public bool Base64DecodePayload { get; set; }
}
