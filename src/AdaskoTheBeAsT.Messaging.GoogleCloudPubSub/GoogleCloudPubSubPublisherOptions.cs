namespace AdaskoTheBeAsT.Messaging.GoogleCloudPubSub;

public sealed class GoogleCloudPubSubPublisherOptions
{
    public string PublisherName { get; set; } = string.Empty;

    public string ProjectId { get; set; } = string.Empty;

    public string TopicId { get; set; } = string.Empty;

    public string? Endpoint { get; set; }

    public bool UseEmulator { get; set; }

    public string? OrderingKey { get; set; }
}
