using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Messaging.Abstractions;

/// <summary>
/// Broker-agnostic queue, stream, or subscription source that delivers leased <see cref="IMessageLease"/> instances.
/// </summary>
public interface IMessageSource
{
    string SourceName { get; }

    Task<IReadOnlyList<IMessageLease>> ReceiveAsync(
        int maxMessages,
        TimeSpan maxWaitTime,
        CancellationToken cancellationToken = default);
}
