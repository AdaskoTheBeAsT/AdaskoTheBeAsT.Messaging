namespace AdaskoTheBeAsT.Messaging.Abstractions;

/// <summary>
/// Standardized W3C trace propagation, envelope metadata, and dead-letter header names
/// carried consistently across all messaging broker implementations.
/// </summary>
public static class MessagingHeaderNames
{
    public const string TraceParent = "traceparent";

    public const string TraceState = "tracestate";

    public const string MessageId = "message-id";

    public const string CorrelationId = "correlation-id";

    public const string Subject = "subject";

    public const string ContentType = "content-type";

    public const string DeadLetterReason = "dead-letter-reason";

    public const string DeadLetterDescription = "dead-letter-description";
}
