using System;
using System.Collections.Generic;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using AwesomeAssertions;
using Azure.Messaging.EventHubs;
using Azure.Messaging.EventHubs.Producer;
using Xunit;

namespace AdaskoTheBeAsT.Messaging.AzureEventHubs.Test;

public sealed class AzureEventHubsMessagingTests
{
    [Fact]
    public async Task SourceSupportsAbandonRequeueCheckpointAndDeadLetterAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var checkpointCount = 0;
        string? dlqReason = null;
        byte[]? dlqBody = null;

        await using var source = new AzureEventHubsMessageSource(
            "eh-in",
            "events-hub",
            (
                body,
                _,
                reason,
                _,
                _) =>
            {
                dlqBody = body;
                dlqReason = reason;
                return Task.CompletedTask;
            });

        await source.EnqueueForTestingAsync(
            partitionId: "0",
            sequenceNumber: 42,
            body: Encoding.UTF8.GetBytes("""{"step":1}"""),
            properties: new Dictionary<string, object>(StringComparer.OrdinalIgnoreCase)
            {
                [MessagingHeaderNames.TraceParent] = "00-1234-5678-01",
                [MessagingHeaderNames.Subject] = "step.done",
                ["x-source"] = "unit",
            },
            messageId: "eh-1",
            checkpointAsync: _ =>
            {
                checkpointCount++;
                return Task.CompletedTask;
            },
            correlationId: "corr-42",
            contentType: "application/json",
            partitionKey: "pk-42",
            cancellationToken: ct);

        var firstBatch = await source.ReceiveAsync(1, TimeSpan.FromSeconds(1), ct);
        firstBatch.Should().ContainSingle();
        var lease1 = firstBatch[0];
        lease1.DeliveryCount.Should().Be(1);
        lease1.MessageId.Should().Be("eh-1");
        lease1.CorrelationId.Should().Be("corr-42");
        lease1.Subject.Should().Be("step.done");
        lease1.PartitionKey.Should().Be("pk-42");
        lease1.TraceParent.Should().Be("00-1234-5678-01");
        lease1.Headers["x-source"].Should().Be("unit");

        await lease1.AbandonAsync(reason: "retry", cancellationToken: ct);
        checkpointCount.Should().Be(0);

        var retryBatch = await source.ReceiveAsync(1, TimeSpan.FromSeconds(1), ct);
        retryBatch.Should().ContainSingle();
        retryBatch[0].DeliveryCount.Should().Be(2);

        await retryBatch[0].DeadLetterAsync("schema-error", "bad json", ct);
        dlqReason.Should().Be("schema-error");
        Encoding.UTF8.GetString(dlqBody!).Should().Be("""{"step":1}""");
        checkpointCount.Should().Be(1);
    }

    [Fact]
    public async Task PublisherMapsEventDataAndWrapsTransientErrorsAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        EventData? captured = null;
        SendEventOptions? capturedOptions = null;

        await using var publisher = new AzureEventHubsMessagePublisher(
            "eh-out",
            (
                data,
                opts,
                _) =>
            {
                captured = data;
                capturedOptions = opts;
                return Task.CompletedTask;
            });

        var msg = OutboundMessage.FromUtf8String(
            """{"eh":true}""",
            messageId: "e-1",
            correlationId: "c-1",
            subject: "telemetry",
            partitionKey: "device-7",
            traceParent: "00-abcd-ef01-01",
            headers: new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["x-k"] = "v",
            });

        await publisher.PublishAsync(msg, ct);

        captured.Should().NotBeNull();
        captured.EventBody.ToString().Should().Be("""{"eh":true}""");
        captured.MessageId.Should().Be("e-1");
        captured.CorrelationId.Should().Be("c-1");
        captured.Properties["x-k"].Should().Be("v");
        captured.Properties[MessagingHeaderNames.Subject].Should().Be("telemetry");
        captured.Properties[MessagingHeaderNames.TraceParent].Should().Be("00-abcd-ef01-01");
        capturedOptions!.PartitionKey.Should().Be("device-7");

        await using var failingPublisher = new AzureEventHubsMessagePublisher(
            "eh-fail",
            (
                _,
                _,
                _) => throw new EventHubsException(isTransient: true, "events-hub", "transient"));

        var act = async () => await failingPublisher.PublishAsync(msg, ct);
        await act.Should().ThrowAsync<TransientBrokerException>();
    }
}
