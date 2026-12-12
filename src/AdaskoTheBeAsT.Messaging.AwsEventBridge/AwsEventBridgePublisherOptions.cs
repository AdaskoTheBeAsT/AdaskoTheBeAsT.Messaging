namespace AdaskoTheBeAsT.Messaging.AwsEventBridge;

public sealed class AwsEventBridgePublisherOptions
{
    public string PublisherName { get; set; } = string.Empty;

    public string EventBusName { get; set; } = "default";

    public string Source { get; set; } = "adaskothebeast.messaging";

    public string DetailType { get; set; } = "Message";

    public string? Region { get; set; }

    public string? ServiceUrl { get; set; }

    public string? AccessKeyId { get; set; }

    public string? SecretAccessKey { get; set; }
}
