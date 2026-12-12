using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Messaging.Abstractions;

/// <summary>
/// Shared helper for draining buffered message channels with a bounded wait timeout.
/// </summary>
public static class MessageChannelHelper
{
    public static async Task<IReadOnlyList<IMessageLease>> ReceiveBufferedAsync<T>(
        ChannelReader<T> reader,
        int maxMessages,
        TimeSpan maxWaitTime,
        Action<List<IMessageLease>, int> drainAction,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(reader);
        ArgumentNullException.ThrowIfNull(drainAction);

        if (maxMessages <= 0)
        {
            return [];
        }

        var leases = new List<IMessageLease>(Math.Min(maxMessages, 32));
        drainAction(leases, maxMessages);
        if (leases.Count > 0)
        {
            return leases;
        }

        var wait = maxWaitTime > TimeSpan.Zero ? maxWaitTime : TimeSpan.FromMilliseconds(100);
        using var waitCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        waitCts.CancelAfter(wait);

        try
        {
            if (await reader.WaitToReadAsync(waitCts.Token).ConfigureAwait(false))
            {
                drainAction(leases, maxMessages);
            }
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            return leases;
        }

        return leases;
    }
}
