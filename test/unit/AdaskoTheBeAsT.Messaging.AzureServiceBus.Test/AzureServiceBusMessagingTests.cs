using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using AwesomeAssertions;
using Azure.Messaging.ServiceBus;
using Moq;
using Xunit;

namespace AdaskoTheBeAsT.Messaging.AzureServiceBus.Test;

public sealed class AzureServiceBusMessagingTests
{
    [Fact]
    public void ConstructorValidatesRequiredOptions()
    {
        var missingSourceName = () => new AzureServiceBusMessageSource(
            new AzureServiceBusSourceOptions
            {
                SourceName = " ",
                QueueName = "q1",
                FullyQualifiedNamespace = "ns.servicebus.windows.net",
            });
        missingSourceName.Should().Throw<ArgumentException>();

        var missingEntity = () => new AzureServiceBusMessageSource(
            new AzureServiceBusSourceOptions
            {
                SourceName = "asb",
                FullyQualifiedNamespace = "ns.servicebus.windows.net",
            });
        missingEntity.Should().Throw<ArgumentException>();

        var missingPubEntity = () => new AzureServiceBusMessagePublisher(
            new AzureServiceBusPublisherOptions
            {
                PublisherName = "pub",
                FullyQualifiedNamespace = "ns.servicebus.windows.net",
            });
        missingPubEntity.Should().Throw<ArgumentException>();
    }

    [Fact]
    public async Task ReceiveAndLeaseLifecyclePropagatesMetadataAndOperationsAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var props = new Dictionary<string, object>(StringComparer.Ordinal)
        {
            [MessagingHeaderNames.TraceParent] = "00-11111111111111111111111111111111-2222222222222222-01",
            [MessagingHeaderNames.TraceState] = "rojo=1",
            ["x-tenant"] = "acme",
        };
        var received = ServiceBusModelFactory.ServiceBusReceivedMessage(
            body: BinaryData.FromString("""{"hello":"asb"}"""),
            messageId: "msg-1",
            correlationId: "corr-1",
            subject: "order.placed",
            contentType: "application/json",
            partitionKey: "pk-1",
            deliveryCount: 2,
            lockTokenGuid: Guid.NewGuid(),
            lockedUntil: DateTimeOffset.UtcNow.AddSeconds(40),
            properties: props);

        var receiver = new Mock<ServiceBusReceiver>(MockBehavior.Strict);
        receiver
            .Setup(r => r.ReceiveMessagesAsync(5, TimeSpan.FromSeconds(1), ct))
            .ReturnsAsync([received]);
        receiver
            .Setup(r => r.RenewMessageLockAsync(received, ct))
            .Returns(Task.CompletedTask);
        receiver
            .Setup(r => r.CompleteMessageAsync(received, ct))
            .Returns(Task.CompletedTask);
        receiver
            .Setup(r => r.AbandonMessageAsync(received, It.IsAny<IDictionary<string, object>?>(), ct))
            .Returns(Task.CompletedTask);
        receiver
            .Setup(r => r.DeadLetterMessageAsync(received, "bad-data", "invalid schema", ct))
            .Returns(Task.CompletedTask);

        await using var source = new AzureServiceBusMessageSource("asb-in", receiver.Object);
        var leases = await source.ReceiveAsync(5, TimeSpan.FromSeconds(1), ct);

        leases.Should().ContainSingle();
        var lease = leases[0];
        lease.GetBodyAsUtf8String().Should().Be("""{"hello":"asb"}""");
        lease.MessageId.Should().Be("msg-1");
        lease.CorrelationId.Should().Be("corr-1");
        lease.Subject.Should().Be("order.placed");
        lease.ContentType.Should().Be("application/json");
        lease.PartitionKey.Should().Be("pk-1");
        lease.DeliveryCount.Should().Be(2);
        lease.TraceParent.Should().Be("00-11111111111111111111111111111111-2222222222222222-01");
        lease.TraceState.Should().Be("rojo=1");
        lease.Headers.Should().ContainKey("x-tenant");

        await lease.RenewLockAsync(ct);
        await lease.CompleteAsync(ct);
        await lease.AbandonAsync(reason: "retry", cancellationToken: ct);
        await lease.DeadLetterAsync("bad-data", "invalid schema", ct);

        receiver.VerifyAll();
    }

    [Fact]
    public async Task PublisherMapsOutboundMessageAndWrapsTransientErrorsAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        ServiceBusMessage? sent = null;

        var sender = new Mock<ServiceBusSender>(MockBehavior.Strict);
        sender
            .Setup(s => s.SendMessageAsync(It.IsAny<ServiceBusMessage>(), ct))
            .Callback<ServiceBusMessage, CancellationToken>((
                m,
                _) => sent = m)
            .Returns(Task.CompletedTask);

        await using var publisher = new AzureServiceBusMessagePublisher("asb-out", sender.Object);
        var outbound = OutboundMessage.FromUtf8String(
            """{"ok":true}""",
            messageId: "m-10",
            correlationId: "c-10",
            subject: "evt",
            partitionKey: "p-10",
            traceParent: "00-aaaa-bbbb-01",
            traceState: "s=1",
            headers: new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["x-env"] = "test",
            });

        await publisher.PublishAsync(outbound, ct);

        sent.Should().NotBeNull();
        sent.Body.ToString().Should().Be("""{"ok":true}""");
        sent.MessageId.Should().Be("m-10");
        sent.CorrelationId.Should().Be("c-10");
        sent.Subject.Should().Be("evt");
        sent.PartitionKey.Should().Be("p-10");
        sent.ApplicationProperties["x-env"].Should().Be("test");
        sent.ApplicationProperties[MessagingHeaderNames.TraceParent].Should().Be("00-aaaa-bbbb-01");
        sent.ApplicationProperties[MessagingHeaderNames.TraceState].Should().Be("s=1");

        sender
            .Setup(s => s.SendMessageAsync(It.IsAny<ServiceBusMessage>(), ct))
            .ThrowsAsync(new ServiceBusException("busy", ServiceBusFailureReason.ServiceBusy));

        var act = async () => await publisher.PublishAsync(outbound, ct);
        await act.Should().ThrowAsync<TransientBrokerException>();
    }
}
