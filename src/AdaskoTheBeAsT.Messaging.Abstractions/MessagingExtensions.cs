using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Text;
using System.Text.Json.Serialization.Metadata;
using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Messaging.Abstractions;

public static class MessagingExtensions
{
    public static string GetBodyAsUtf8String(this IMessageLease lease)
    {
        ArgumentNullException.ThrowIfNull(lease);

        return lease.Body.IsEmpty ? string.Empty : Encoding.UTF8.GetString(lease.Body.Span);
    }

    public static bool TryDeserializeJson<T>(
        this IMessageLease lease,
        JsonTypeInfo<T> jsonTypeInfo,
        [NotNullWhen(true)] out T? value,
        out string? errorReason)
    {
        ArgumentNullException.ThrowIfNull(lease);

        return JsonMessageSerializer.TryDeserialize(lease.Body.Span, jsonTypeInfo, out value, out errorReason);
    }

#pragma warning disable S107 // Convenience extension exposes optional outbound envelope properties.
    public static Task PublishJsonAsync<T>(
        this IMessagePublisher publisher,
        T payload,
        JsonTypeInfo<T> jsonTypeInfo,
        string? messageId = null,
        string? correlationId = null,
        string? subject = null,
        string? partitionKey = null,
        string? traceParent = null,
        string? traceState = null,
        IReadOnlyDictionary<string, string>? headers = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(publisher);

        var message = OutboundMessage.FromJson(
            payload,
            jsonTypeInfo,
            messageId,
            correlationId,
            subject,
            partitionKey,
            traceParent,
            traceState,
            headers);

        return publisher.PublishAsync(message, cancellationToken);
    }
#pragma warning restore S107
}
