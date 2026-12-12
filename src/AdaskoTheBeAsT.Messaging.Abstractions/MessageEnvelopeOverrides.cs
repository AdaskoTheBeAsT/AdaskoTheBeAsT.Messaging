namespace AdaskoTheBeAsT.Messaging.Abstractions;

/// <summary>
/// Envelope property overrides evaluated ahead of header dictionary values when creating <see cref="MessageLeaseMetadata"/>.
/// </summary>
public readonly record struct MessageEnvelopeOverrides(
    string? MessageId = null,
    string? CorrelationId = null,
    string? Subject = null,
    string? ContentType = null,
    string? PartitionKey = null);
