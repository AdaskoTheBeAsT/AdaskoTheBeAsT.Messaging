namespace AdaskoTheBeAsT.Messaging.AwsSns;

public sealed class AwsSnsPublisherOptions
{
    public string PublisherName { get; set; } = string.Empty;

    public string TopicArn { get; set; } = string.Empty;

    public string? Region { get; set; }

    public string? ServiceUrl { get; set; }

    public string? AccessKeyId { get; set; }

    public string? SecretAccessKey { get; set; }

    /// <summary>
    /// Optional default FIFO SNS topic <c>MessageGroupId</c>. Leave null for standard SNS topics.
    /// </summary>
    public string? MessageGroupId { get; set; }
}
