namespace AdaskoTheBeAsT.Messaging.AwsSqs;

public sealed class AwsSqsSourceOptions
{
    public string SourceName { get; set; } = "aws-sqs";

    public string QueueUrl { get; set; } = string.Empty;

    public string? DeadLetterQueueUrl { get; set; }

    public string? Region { get; set; }

    public string? ServiceUrl { get; set; }

    public string? AccessKeyId { get; set; }

    public string? SecretAccessKey { get; set; }

    public int VisibilityTimeoutSeconds { get; set; } = 60;

    /// <summary>
    /// When <see langword="true" />, detects Amazon SNS Notification JSON envelopes delivered to SQS
    /// and unwraps the inner <c>Message</c> payload and <c>MessageAttributes</c>.
    /// </summary>
    public bool UnwrapSnsEnvelope { get; set; }
}
