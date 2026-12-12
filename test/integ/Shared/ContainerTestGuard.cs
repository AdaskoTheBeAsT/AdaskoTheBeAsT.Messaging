using System;
using System.Text.Json.Serialization;
using AdaskoTheBeAsT.Messaging.Abstractions;
using AwesomeAssertions;
using Xunit;

namespace AdaskoTheBeAsT.Messaging.IntegrationTest.Shared;

internal static partial class ContainerTestGuard
{
    internal const string OptInEnvVar = "MESSAGING_RUN_CONTAINER_TESTS";

    internal static bool IsEnabled =>
        string.Equals(
            Environment.GetEnvironmentVariable(OptInEnvVar),
            "true",
            StringComparison.OrdinalIgnoreCase);

    internal static void SkipUnlessEnabled() =>
        Assert.SkipUnless(
            IsEnabled,
            $"Set {OptInEnvVar}=true to run Testcontainers integration tests.");

    internal static IntegrationPayload DeserializePayload(string json)
    {
        var ok = JsonMessageSerializer.TryDeserialize(
            json,
            IntegrationPayloadJsonContext.Default.IntegrationPayload,
            out var payload,
            out var error);
        ok.Should().BeTrue(error);
        payload.Should().NotBeNull();
        return payload;
    }

    internal static IntegrationPayload DeserializePayload(ReadOnlySpan<byte> utf8)
    {
        var ok = JsonMessageSerializer.TryDeserialize(
            utf8,
            IntegrationPayloadJsonContext.Default.IntegrationPayload,
            out var payload,
            out var error);
        ok.Should().BeTrue(error);
        payload.Should().NotBeNull();
        return payload;
    }

    internal static OutboundMessage CreateOutboundMessage(
        IntegrationPayload payload,
        string? messageId = null,
        string? correlationId = null,
        string? subject = null,
        string? partitionKey = null,
        string? traceParent = null,
        string? traceState = null) =>
        OutboundMessage.FromJson(
            payload,
            IntegrationPayloadJsonContext.Default.IntegrationPayload,
            messageId: messageId ?? payload.Id,
            correlationId: correlationId ?? payload.CorrelationId,
            subject: subject,
            partitionKey: partitionKey,
            traceParent: traceParent,
            traceState: traceState);

    internal sealed record IntegrationPayload(
        string Id,
        string CorrelationId,
        string Kind,
        int Sequence);

    [JsonSerializable(typeof(IntegrationPayload))]
    internal sealed partial class IntegrationPayloadJsonContext : JsonSerializerContext;
}
