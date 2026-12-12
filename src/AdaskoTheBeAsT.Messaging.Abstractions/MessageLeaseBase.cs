using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Messaging.Abstractions;

/// <summary>
/// Base class for <see cref="IMessageLease"/> implementations sharing standard envelope metadata properties.
/// </summary>
public abstract class MessageLeaseBase : IMessageLease
{
    protected MessageLeaseBase(MessageLeaseMetadata metadata)
    {
        ArgumentNullException.ThrowIfNull(metadata);

        DeliveryId = metadata.DeliveryId;
        DeliveryCount = metadata.DeliveryCount;
        Body = metadata.Body;
        MessageId = metadata.MessageId;
        CorrelationId = metadata.CorrelationId;
        Subject = metadata.Subject;
        ContentType = metadata.ContentType;
        PartitionKey = metadata.PartitionKey;
        Headers = metadata.Headers;
        TraceParent = metadata.TraceParent;
        TraceState = metadata.TraceState;
    }

    public string DeliveryId { get; }

    public int DeliveryCount { get; }

    public ReadOnlyMemory<byte> Body { get; }

    public string? MessageId { get; }

    public string? CorrelationId { get; }

    public string? Subject { get; }

    public string? ContentType { get; }

    public string? PartitionKey { get; }

    public IReadOnlyDictionary<string, string> Headers { get; }

    public string? TraceParent { get; }

    public string? TraceState { get; }

    public virtual TimeSpan? RecommendedRenewInterval => TimeSpan.Zero;

    public virtual Task RenewLockAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

    public abstract Task CompleteAsync(CancellationToken cancellationToken = default);

    public abstract Task AbandonAsync(
        TimeSpan? visibilityDelay = null,
        string? reason = null,
        CancellationToken cancellationToken = default);

    public abstract Task DeadLetterAsync(
        string reason,
        string? description = null,
        CancellationToken cancellationToken = default);

    public async ValueTask DisposeAsync()
    {
        await DisposeAsyncCore().ConfigureAwait(false);
        GC.SuppressFinalize(this);
    }

    protected virtual ValueTask DisposeAsyncCore() => ValueTask.CompletedTask;
}
