using System;
using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Messaging.Abstractions;

/// <summary>
/// Delegate-backed <see cref="IMessageLease"/> implementation for brokers whose settlement actions are callback-driven.
/// </summary>
public sealed class DelegateMessageLease(
    MessageLeaseMetadata metadata,
    Func<CancellationToken, Task> completeAsync,
    Func<CancellationToken, Task> abandonAsync,
    Func<string, string?, CancellationToken, Task> deadLetterAsync)
    : MessageLeaseBase(metadata)
{
    private readonly Func<CancellationToken, Task> _completeAsync =
        completeAsync ?? throw new ArgumentNullException(nameof(completeAsync));

    private readonly Func<CancellationToken, Task> _abandonAsync =
        abandonAsync ?? throw new ArgumentNullException(nameof(abandonAsync));

    private readonly Func<string, string?, CancellationToken, Task> _deadLetterAsync =
        deadLetterAsync ?? throw new ArgumentNullException(nameof(deadLetterAsync));

    public DelegateMessageLease(
        MessageLeaseMetadata metadata,
        Func<CancellationToken, Task> completeAsync,
        Action abandonAction,
        Func<string, string?, CancellationToken, Task> deadLetterAsync)
        : this(
            metadata,
            completeAsync,
            CreateAbandonCallback(abandonAction),
            deadLetterAsync)
    {
    }

    public override Task CompleteAsync(CancellationToken cancellationToken = default) =>
        _completeAsync(cancellationToken);

    public override Task AbandonAsync(
        TimeSpan? visibilityDelay = null,
        string? reason = null,
        CancellationToken cancellationToken = default) =>
        _abandonAsync(cancellationToken);

    public override Task DeadLetterAsync(
        string reason,
        string? description = null,
        CancellationToken cancellationToken = default) =>
        _deadLetterAsync(reason, description, cancellationToken);

    private static Func<CancellationToken, Task> CreateAbandonCallback(Action abandonAction)
    {
        ArgumentNullException.ThrowIfNull(abandonAction);
        return _ =>
        {
            abandonAction();
            return Task.CompletedTask;
        };
    }
}
