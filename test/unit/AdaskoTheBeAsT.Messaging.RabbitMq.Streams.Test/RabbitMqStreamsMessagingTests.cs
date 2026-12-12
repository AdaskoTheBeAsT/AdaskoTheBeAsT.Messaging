using System;
using System.Collections.Generic;
using System.Text;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using AwesomeAssertions;
using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;
using Xunit;

namespace AdaskoTheBeAsT.Messaging.RabbitMq.Streams.Test;

public sealed class RabbitMqStreamsMessagingTests
{
    [Fact]
    public async Task SourceRequeuesOnAbandonStoresOffsetOnCompleteAndForwardsDeadLetterAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var storedOffsets = new List<ulong>();
        string? dlqReason = null;

        await using var source = new RabbitMqStreamsMessageSource(
            "rmqs-in",
            "orders-stream",
            "worker-1",
            (
                offset,
                _) =>
            {
                storedOffsets.Add(offset);
                return Task.CompletedTask;
            },
            (
                _,
                _,
                reason,
                _,
                _) =>
            {
                dlqReason = reason;
                return Task.CompletedTask;
            });

        await source.EnqueueForTestingAsync(
            offset: 100UL,
            body: Encoding.UTF8.GetBytes("""{"stream":true}"""),
            applicationProperties: new Dictionary<string, object>(StringComparer.OrdinalIgnoreCase)
            {
                [MessagingHeaderNames.TraceParent] = "00-1111-2222-01",
            },
            messageId: "sm-100",
            correlationId: "sc-100",
            subject: "stream.event",
            contentType: "application/json",
            groupId: "g-1",
            cancellationToken: ct);

        var first = await source.ReceiveAsync(1, TimeSpan.FromSeconds(1), ct);
        first.Should().ContainSingle();
        first[0].DeliveryCount.Should().Be(1);
        first[0].MessageId.Should().Be("sm-100");
        first[0].PartitionKey.Should().Be("g-1");
        first[0].TraceParent.Should().Be("00-1111-2222-01");

        await first[0].AbandonAsync(cancellationToken: ct);
        storedOffsets.Should().BeEmpty();

        var retry = await source.ReceiveAsync(1, TimeSpan.FromSeconds(1), ct);
        retry.Should().ContainSingle();
        retry[0].DeliveryCount.Should().Be(2);

        await retry[0].DeadLetterAsync("schema-invalid", "missing field", ct);
        dlqReason.Should().Be("schema-invalid");
        storedOffsets.Should().ContainSingle().Which.Should().Be(100UL);
    }

    [Fact]
    public async Task PublisherSendsConfirmedAndThrowsTransientWhenNotConfirmedAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        Message? captured = null;

        await using var okPublisher = new RabbitMqStreamsMessagePublisher(
            "rmqs-out",
            "orders-stream",
            (
                msg,
                _) =>
            {
                captured = msg;
                return Task.FromResult(ConfirmationStatus.Confirmed);
            });

        var outbound = OutboundMessage.FromUtf8String(
            """{"s":1}""",
            messageId: "m-1",
            correlationId: "c-1",
            subject: "sub",
            partitionKey: "grp-1",
            traceParent: "00-aaaa-bbbb-01");

        await okPublisher.PublishAsync(outbound, ct);
        captured.Should().NotBeNull();
        captured.Properties.MessageId.Should().Be("m-1");
        captured.Properties.Subject.Should().Be("sub");
        captured.Properties.GroupId.Should().Be("grp-1");
        captured.ApplicationProperties[MessagingHeaderNames.TraceParent].Should().Be("00-aaaa-bbbb-01");

        await using var failedPublisher = new RabbitMqStreamsMessagePublisher(
            "rmqs-fail",
            "orders-stream",
            (
                _,
                _) => Task.FromResult(ConfirmationStatus.ClientTimeoutError));

        var act = async () => await failedPublisher.PublishAsync(outbound, ct);
        await act.Should().ThrowAsync<TransientBrokerException>();
    }
}
