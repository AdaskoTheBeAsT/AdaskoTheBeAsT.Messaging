using System;
using System.Collections.Generic;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using AwesomeAssertions;
using Moq;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;
using Xunit;

namespace AdaskoTheBeAsT.Messaging.RabbitMq.Test;

public sealed class RabbitMqMessagingTests
{
    [Fact]
    public async Task SourceReceivesAndSupportsAckNackAndDeadLetterExchangeAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        AsyncEventingBasicConsumer? capturedConsumer = null;

        var channel = new Mock<IChannel>(MockBehavior.Strict);
        channel.SetupGet(c => c.IsOpen).Returns(value: true);
        channel.Setup(c => c.BasicQosAsync(0, 16, global: false, ct)).Returns(Task.CompletedTask);
        channel
            .Setup(c => c.BasicConsumeAsync(
                "work-q",
                autoAck: false,
                It.IsAny<string>(),
                It.IsAny<bool>(),
                It.IsAny<bool>(),
                It.IsAny<IDictionary<string, object?>?>(),
                It.IsAny<IAsyncBasicConsumer>(),
                ct))
            .Callback<string, bool, string, bool, bool, IDictionary<string, object?>?, IAsyncBasicConsumer,
                CancellationToken>((
                _,
                _,
                _,
                _,
                _,
                _,
                consumer,
                _) => capturedConsumer = consumer as AsyncEventingBasicConsumer)
            .ReturnsAsync("ctag-1");
        channel.Setup(c => c.BasicAckAsync(11UL, multiple: false, ct)).Returns(ValueTask.CompletedTask);
        channel
            .Setup(c => c.BasicPublishAsync(
                "dlx",
                "work-q.dlq",
                mandatory: false,
                It.IsAny<BasicProperties>(),
                It.IsAny<ReadOnlyMemory<byte>>(),
                ct))
            .Returns(ValueTask.CompletedTask);
        channel.Setup(c => c.BasicAckAsync(12UL, multiple: false, ct)).Returns(ValueTask.CompletedTask);
        channel.Setup(c => c.BasicCancelAsync("ctag-1", noWait: false, It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);

        await using var source = new RabbitMqMessageSource(
            "rmq-in",
            "work-q",
            channel.Object,
            deadLetterExchange: "dlx",
            deadLetterRoutingKey: "work-q.dlq");

        var empty = await source.ReceiveAsync(1, TimeSpan.FromMilliseconds(20), ct);
        empty.Should().BeEmpty();
        capturedConsumer.Should().NotBeNull();

        var props = new BasicProperties
        {
            MessageId = "rmq-11",
            CorrelationId = "corr-11",
            Type = "file.ready",
            ContentType = "application/json",
            Headers = new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase)
            {
                ["x-delivery-count"] = 2L,
                [MessagingHeaderNames.TraceParent] = Encoding.UTF8.GetBytes("00-1111-2222-01"),
            },
        };

        await capturedConsumer.HandleBasicDeliverAsync(
            "ctag-1",
            11UL,
            redelivered: true,
            exchange: "ex",
            routingKey: "rk-1",
            properties: props,
            body: Encoding.UTF8.GetBytes("""{"n":11}"""),
            cancellationToken: ct);
        await capturedConsumer.HandleBasicDeliverAsync(
            "ctag-1",
            12UL,
            redelivered: false,
            exchange: "ex",
            routingKey: "rk-2",
            properties: props,
            body: Encoding.UTF8.GetBytes("""{"n":12}"""),
            cancellationToken: ct);

        var leases = await source.ReceiveAsync(2, TimeSpan.FromSeconds(1), ct);
        leases.Should().HaveCount(2);
        leases[0].DeliveryCount.Should().Be(3);
        leases[0].MessageId.Should().Be("rmq-11");
        leases[0].CorrelationId.Should().Be("corr-11");
        leases[0].Subject.Should().Be("file.ready");
        leases[0].PartitionKey.Should().Be("rk-1");
        leases[0].TraceParent.Should().Be("00-1111-2222-01");

        await leases[0].CompleteAsync(ct);
        await leases[1].DeadLetterAsync("bad-payload", "failed validation", ct);

        channel.Verify(c => c.BasicAckAsync(11UL, multiple: false, ct), Times.Once);
        channel.Verify(c => c.BasicAckAsync(12UL, multiple: false, ct), Times.Once);
    }

    [Fact]
    public async Task PublisherPublishesAndWrapsTransientChannelErrorsAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        BasicProperties? capturedProps = null;
        string? capturedRoutingKey = null;

        var channel = new Mock<IChannel>(MockBehavior.Strict);
        channel
            .Setup(c => c.BasicPublishAsync(
                "events",
                It.IsAny<string>(),
                mandatory: false,
                It.IsAny<BasicProperties>(),
                It.IsAny<ReadOnlyMemory<byte>>(),
                ct))
            .Callback<string, string, bool, BasicProperties, ReadOnlyMemory<byte>, CancellationToken>((
                _,
                rk,
                _,
                props,
                _,
                _) =>
            {
                capturedRoutingKey = rk;
                capturedProps = props;
            })
            .Returns(ValueTask.CompletedTask);

        await using var publisher = new RabbitMqMessagePublisher("rmq-out", "events", string.Empty, channel.Object);
        var msg = OutboundMessage.FromUtf8String(
            """{"ok":true}""",
            messageId: "m-1",
            correlationId: "c-1",
            subject: "order.shipped",
            partitionKey: "orders.eu",
            traceParent: "00-aaaa-bbbb-01");

        await publisher.PublishAsync(msg, ct);
        capturedRoutingKey.Should().Be("orders.eu");
        capturedProps!.MessageId.Should().Be("m-1");
        capturedProps.Type.Should().Be("order.shipped");
        capturedProps.Headers![MessagingHeaderNames.TraceParent].Should().Be("00-aaaa-bbbb-01");

        channel
            .Setup(c => c.BasicPublishAsync(
                "events",
                It.IsAny<string>(),
                mandatory: false,
                It.IsAny<BasicProperties>(),
                It.IsAny<ReadOnlyMemory<byte>>(),
                ct))
            .ThrowsAsync(new AlreadyClosedException(new ShutdownEventArgs(ShutdownInitiator.Peer, 320, "closed")));

        var act = async () => await publisher.PublishAsync(msg, ct);
        await act.Should().ThrowAsync<TransientBrokerException>();
    }
}
