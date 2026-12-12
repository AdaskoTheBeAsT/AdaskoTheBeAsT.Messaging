using System;
using System.Collections.Generic;
using System.Linq;

namespace AdaskoTheBeAsT.Messaging.Abstractions;

/// <summary>
/// Shared helpers for mapping standardized messaging headers and outbound attributes across broker packages.
/// </summary>
public static class MessagingMetadataHelper
{
    public static string? GetHeaderValue(
        IReadOnlyDictionary<string, string> headers,
        string key)
    {
        ArgumentNullException.ThrowIfNull(headers);
        ArgumentException.ThrowIfNullOrWhiteSpace(key);

        return headers.TryGetValue(key, out var value) && !string.IsNullOrWhiteSpace(value)
            ? value.Trim()
            : null;
    }

    public static string? ResolveValueOrHeader(
        string? primaryValue,
        IReadOnlyDictionary<string, string> headers,
        string headerName) =>
        !string.IsNullOrWhiteSpace(primaryValue)
            ? primaryValue
            : GetHeaderValue(headers, headerName);

    public static MessageLeaseMetadata CreateLeaseMetadata(
        string fallbackDeliveryId,
        int deliveryCount,
        ReadOnlyMemory<byte> body,
        IReadOnlyDictionary<string, string> headers,
        MessageEnvelopeOverrides? overrides = null)
    {
        ArgumentNullException.ThrowIfNull(fallbackDeliveryId);
        ArgumentNullException.ThrowIfNull(headers);

        var traceParent = GetHeaderValue(headers, MessagingHeaderNames.TraceParent);
        var traceState = GetHeaderValue(headers, MessagingHeaderNames.TraceState);
        var messageId = ResolveValueOrHeader(overrides?.MessageId, headers, MessagingHeaderNames.MessageId);
        var correlationId = ResolveValueOrHeader(overrides?.CorrelationId, headers, MessagingHeaderNames.CorrelationId);
        var subject = ResolveValueOrHeader(overrides?.Subject, headers, MessagingHeaderNames.Subject);
        var contentType = ResolveValueOrHeader(overrides?.ContentType, headers, MessagingHeaderNames.ContentType);
        var partitionKey = !string.IsNullOrWhiteSpace(overrides?.PartitionKey)
            ? overrides.Value.PartitionKey
            : null;
        var deliveryId = !string.IsNullOrWhiteSpace(messageId)
            ? messageId
            : fallbackDeliveryId;

        return new MessageLeaseMetadata
        {
            DeliveryId = deliveryId,
            DeliveryCount = deliveryCount,
            Body = body,
            MessageId = messageId,
            CorrelationId = correlationId,
            Subject = subject,
            ContentType = contentType,
            PartitionKey = partitionKey,
            Headers = headers,
            TraceParent = traceParent,
            TraceState = traceState,
        };
    }

    public static Dictionary<string, TAttribute> BuildStringAttributes<TAttribute>(
        OutboundMessage message,
        Func<string, TAttribute> createAttribute,
        bool includeSubject = true)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(createAttribute);

        var attributes = new Dictionary<string, TAttribute>(StringComparer.Ordinal);

        if (message.Headers is not null)
        {
            foreach (var pair in message.Headers.Where(static kv =>
                         !string.IsNullOrWhiteSpace(kv.Key) && !string.IsNullOrEmpty(kv.Value)))
            {
                attributes[pair.Key.Trim()] = createAttribute(pair.Value);
            }
        }

        AddIfNotWhiteSpace(attributes, MessagingHeaderNames.MessageId, message.MessageId, createAttribute);
        AddIfNotWhiteSpace(attributes, MessagingHeaderNames.CorrelationId, message.CorrelationId, createAttribute);
        if (includeSubject)
        {
            AddIfNotWhiteSpace(attributes, MessagingHeaderNames.Subject, message.Subject, createAttribute);
        }

        AddIfNotWhiteSpace(attributes, MessagingHeaderNames.ContentType, message.ContentType, createAttribute);
        AddIfNotWhiteSpace(attributes, MessagingHeaderNames.TraceParent, message.TraceParent, createAttribute);
        AddIfNotWhiteSpace(attributes, MessagingHeaderNames.TraceState, message.TraceState, createAttribute);

        return attributes;
    }

    private static void AddIfNotWhiteSpace<TAttribute>(
        Dictionary<string, TAttribute> attributes,
        string key,
        string? value,
        Func<string, TAttribute> createAttribute)
    {
        ArgumentNullException.ThrowIfNull(createAttribute);

        if (!string.IsNullOrWhiteSpace(value))
        {
            attributes[key] = createAttribute(value.Trim());
        }
    }
}
