using System.Collections.Generic;

namespace AdaskoTheBeAsT.Messaging.AzureStorageQueue;

public sealed class AzureStorageQueueProvidersOptions
{
    public const string SectionName = "Messaging:Azure";

    public List<AzureStorageQueueSourceOptions> StorageQueueSources { get; } = [];

    public List<AzureStorageQueuePublisherOptions> StorageQueuePublishers { get; } = [];
}
