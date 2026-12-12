namespace AdaskoTheBeAsT.Messaging.AwsSqs;

public sealed class AwsSqsPublisherOptions
{
    public string PublisherName { get; set; } = string.Empty;

    public string QueueUrl { get; set; } = string.Empty;

    public string? Region { get; set; }

    public string? ServiceUrl { get; set; }

    public string? AccessKeyId { get; set; }

    public string? SecretAccessKey { get; set; }

    /// <summary>
    /// Optional default FIFO queue <c>MessageGroupId</c>. Leave null for standard SQS queues.
    /// </summary>
    public string? MessageGroupId { get; set; }
}
