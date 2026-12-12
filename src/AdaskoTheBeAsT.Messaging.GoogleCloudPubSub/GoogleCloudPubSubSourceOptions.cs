namespace AdaskoTheBeAsT.Messaging.GoogleCloudPubSub;

public sealed class GoogleCloudPubSubSourceOptions
{
    public string SourceName { get; set; } = "gcp-pubsub";

    public string ProjectId { get; set; } = string.Empty;

    public string SubscriptionId { get; set; } = string.Empty;

    public string? DeadLetterTopicProjectId { get; set; }

    public string? DeadLetterTopicId { get; set; }

    /// <summary>
    /// Optional Pub/Sub endpoint override (e.g., local Pub/Sub emulator <c>localhost:8085</c>).
    /// </summary>
    public string? Endpoint { get; set; }

    public bool UseEmulator { get; set; }

    public int AckDeadlineSeconds { get; set; } = 60;
}
