using System;
using System.Collections.Generic;

namespace AdaskoTheBeAsT.Messaging.Abstractions;

/// <summary>
/// Immutable envelope metadata carried by an <see cref="IMessageLease"/> implementation.
/// </summary>
public sealed record MessageLeaseMetadata
{
    private static readonly IReadOnlyDictionary<string, string> EmptyHeaders =
        new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

    public required string DeliveryId { get; init; }

    public int DeliveryCount { get; init; } = 1;

    public ReadOnlyMemory<byte> Body { get; init; }

    public string? MessageId { get; init; }

    public string? CorrelationId { get; init; }

    public string? Subject { get; init; }

    public string? ContentType { get; init; }

    public string? PartitionKey { get; init; }

    public IReadOnlyDictionary<string, string> Headers { get; init; } = EmptyHeaders;

    public string? TraceParent { get; init; }

    public string? TraceState { get; init; }
}
