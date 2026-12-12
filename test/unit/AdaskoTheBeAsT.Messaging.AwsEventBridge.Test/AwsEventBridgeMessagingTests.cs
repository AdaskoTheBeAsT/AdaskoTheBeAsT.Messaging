using System;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Amazon.EventBridge;
using Amazon.EventBridge.Model;
using AwesomeAssertions;
using Moq;
using Xunit;

namespace AdaskoTheBeAsT.Messaging.AwsEventBridge.Test;

public sealed class AwsEventBridgeMessagingTests
{
    [Fact]
    public async Task PublishMapsDetailTypeTraceAndHandlesFailedEntriesAndTransientErrorsAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        PutEventsRequest? captured = null;

        var eb = new Mock<IAmazonEventBridge>(MockBehavior.Strict);
        eb.Setup(c => c.PutEventsAsync(It.IsAny<PutEventsRequest>(), ct))
            .Callback<PutEventsRequest, CancellationToken>((
                r,
                _) => captured = r)
            .ReturnsAsync(
                new PutEventsResponse
                {
                    FailedEntryCount = 0,
                    Entries =
                    [
                        new PutEventsResultEntry
                        {
                            EventId = "ev-1",
                        },
                    ],
                });

        using var publisher = new AwsEventBridgeMessagePublisher(
            "eb-out",
            "custom-bus",
            eb.Object,
            source: "acme.orders",
            detailType: "DefaultEvent");

        var msg = OutboundMessage.FromUtf8String(
            """{"orderId":"o-1"}""",
            messageId: "m-1",
            subject: "OrderCreated",
            traceParent: "Root=1-abc-def");

        await publisher.PublishAsync(msg, ct);

        captured.Should().NotBeNull();
        captured.Entries.Should().ContainSingle();
        var entry = captured.Entries[0];
        entry.EventBusName.Should().Be("custom-bus");
        entry.Source.Should().Be("acme.orders");
        entry.DetailType.Should().Be("OrderCreated");
        entry.Detail.Should().Be("""{"orderId":"o-1"}""");
        entry.TraceHeader.Should().Be("Root=1-abc-def");

        eb.Setup(c => c.PutEventsAsync(It.IsAny<PutEventsRequest>(), ct))
            .ReturnsAsync(
                new PutEventsResponse
                {
                    FailedEntryCount = 1,
                    Entries =
                    [
                        new PutEventsResultEntry
                        {
                            ErrorCode = "ThrottlingException",
                            ErrorMessage = "slow down",
                        },
                    ],
                });

        var failedEntryAct = async () => await publisher.PublishAsync(msg, ct);
        await failedEntryAct.Should().ThrowAsync<TransientBrokerException>();

        eb.Setup(c => c.PutEventsAsync(It.IsAny<PutEventsRequest>(), ct))
            .ThrowsAsync(
                new AmazonEventBridgeException("server error")
                {
                    StatusCode = HttpStatusCode.InternalServerError,
                });

        var transientAct = async () => await publisher.PublishAsync(msg, ct);
        await transientAct.Should().ThrowAsync<TransientBrokerException>();
    }
}
