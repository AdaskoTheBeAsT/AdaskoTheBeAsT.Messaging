using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Messaging.Abstractions;

/// <summary>
/// Represents an active, leased raw message pulled from a queue, stream, or subscription.
/// </summary>
public interface IMessageLease : IAsyncDisposable
{
    string DeliveryId { get; }

    int DeliveryCount { get; }

    ReadOnlyMemory<byte> Body { get; }

    string? MessageId { get; }

    string? CorrelationId { get; }

    string? Subject { get; }

    string? ContentType { get; }

    string? PartitionKey { get; }

    IReadOnlyDictionary<string, string> Headers { get; }

    string? TraceParent { get; }

    string? TraceState { get; }

    TimeSpan? RecommendedRenewInterval { get; }

    Task RenewLockAsync(CancellationToken cancellationToken = default);

    Task CompleteAsync(CancellationToken cancellationToken = default);

    Task AbandonAsync(
        TimeSpan? visibilityDelay = null,
        string? reason = null,
        CancellationToken cancellationToken = default);

    Task DeadLetterAsync(
        string reason,
        string? description = null,
        CancellationToken cancellationToken = default);
}
