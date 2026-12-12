using System;
using System.Collections.Generic;
using System.Text;
using System.Text.Json.Serialization.Metadata;

namespace AdaskoTheBeAsT.Messaging.Abstractions;

/// <summary>
/// Payload-agnostic outbound message envelope passed to <see cref="IMessagePublisher.PublishAsync"/>.
/// </summary>
public sealed record OutboundMessage
{
    private const string DefaultContentType = "application/json";

    public ReadOnlyMemory<byte> Body { get; init; }

    public string? MessageId { get; init; }

    public string? CorrelationId { get; init; }

    public string? Subject { get; init; }

    public string ContentType { get; init; } = DefaultContentType;

    public string? PartitionKey { get; init; }

    public string? TraceParent { get; init; }

    public string? TraceState { get; init; }

    public IReadOnlyDictionary<string, string>? Headers { get; init; }

#pragma warning disable S107 // Factory exposes optional outbound envelope properties.
    public static OutboundMessage FromUtf8String(
        string payload,
        string? messageId = null,
        string? correlationId = null,
        string? subject = null,
        string contentType = DefaultContentType,
        string? partitionKey = null,
        string? traceParent = null,
        string? traceState = null,
        IReadOnlyDictionary<string, string>? headers = null)
    {
        ArgumentNullException.ThrowIfNull(payload);

        return new OutboundMessage
        {
            Body = Encoding.UTF8.GetBytes(payload),
            MessageId = messageId,
            CorrelationId = correlationId,
            Subject = subject,
            ContentType = string.IsNullOrWhiteSpace(contentType) ? DefaultContentType : contentType,
            PartitionKey = partitionKey,
            TraceParent = traceParent,
            TraceState = traceState,
            Headers = headers,
        };
    }
#pragma warning restore S107

#pragma warning disable S107 // Factory exposes optional outbound envelope properties.
    public static OutboundMessage FromJson<T>(
        T payload,
        JsonTypeInfo<T> jsonTypeInfo,
        string? messageId = null,
        string? correlationId = null,
        string? subject = null,
        string? partitionKey = null,
        string? traceParent = null,
        string? traceState = null,
        IReadOnlyDictionary<string, string>? headers = null)
    {
        ArgumentNullException.ThrowIfNull(payload);
        ArgumentNullException.ThrowIfNull(jsonTypeInfo);

        return new OutboundMessage
        {
            Body = JsonMessageSerializer.SerializeToUtf8Bytes(payload, jsonTypeInfo),
            MessageId = messageId,
            CorrelationId = correlationId,
            Subject = subject,
            ContentType = DefaultContentType,
            PartitionKey = partitionKey,
            TraceParent = traceParent,
            TraceState = traceState,
            Headers = headers,
        };
    }
#pragma warning restore S107

    public string GetBodyAsUtf8String() => Body.IsEmpty ? string.Empty : Encoding.UTF8.GetString(Body.Span);
}
