using System.Collections.Generic;

namespace AdaskoTheBeAsT.Messaging.GoogleCloudPubSub;

public sealed class GoogleCloudPubSubProvidersOptions
{
    public const string SectionName = "Messaging:GoogleCloud";

    public List<GoogleCloudPubSubSourceOptions> PubSubSources { get; } = [];

    public List<GoogleCloudPubSubPublisherOptions> PubSubPublishers { get; } = [];
}
