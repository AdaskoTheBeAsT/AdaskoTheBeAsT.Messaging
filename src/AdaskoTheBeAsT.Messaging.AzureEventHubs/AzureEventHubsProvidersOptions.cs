using System.Collections.Generic;

namespace AdaskoTheBeAsT.Messaging.AzureEventHubs;

public sealed class AzureEventHubsProvidersOptions
{
    public const string SectionName = "Messaging:Azure";

    public List<AzureEventHubsSourceOptions> EventHubsSources { get; } = [];

    public List<AzureEventHubsPublisherOptions> EventHubsPublishers { get; } = [];
}
