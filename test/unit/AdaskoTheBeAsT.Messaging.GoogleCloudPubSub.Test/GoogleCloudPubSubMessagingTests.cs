using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using AwesomeAssertions;
using Google.Api.Gax.Grpc;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Grpc.Core;
using Moq;
using Xunit;

namespace AdaskoTheBeAsT.Messaging.GoogleCloudPubSub.Test;

public sealed class GoogleCloudPubSubMessagingTests
{
    private static readonly string[] ExpectedAckIds = ["ack-1"];

    [Fact]
    public async Task SourcePullsAndSupportsRenewAbandonAndDeadLetterTopicAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var subName = SubscriptionName.FromProjectSubscription("proj-1", "sub-1");
        var dlqTopic = TopicName.FromProjectTopic("proj-1", "dlq-1");

        var msg = new PubsubMessage
        {
            MessageId = "pm-1",
            Data = ByteString.CopyFromUtf8("""{"gcp":true}"""),
            OrderingKey = "ord-1",
        };
        msg.Attributes[MessagingHeaderNames.CorrelationId] = "corr-1";
        msg.Attributes[MessagingHeaderNames.Subject] = "file.uploaded";
        msg.Attributes[MessagingHeaderNames.TraceParent] = "00-1111-2222-01";

        var subscriber = new Mock<SubscriberServiceApiClient>(MockBehavior.Strict);
        subscriber
            .Setup(c => c.PullAsync(It.IsAny<PullRequest>(), It.IsAny<CallSettings>()))
            .ReturnsAsync(
                new PullResponse
                {
                    ReceivedMessages =
                    {
                        new ReceivedMessage
                        {
                            AckId = "ack-1",
                            DeliveryAttempt = 2,
                            Message = msg,
                        },
                    },
                });
        subscriber
            .Setup(c => c.ModifyAckDeadlineAsync(
                subName,
                It.Is<IEnumerable<string>>(ids => ids.SequenceEqual(ExpectedAckIds)),
                60,
                ct))
            .Returns(Task.CompletedTask);
        subscriber
            .Setup(c => c.ModifyAckDeadlineAsync(
                subName,
                It.Is<IEnumerable<string>>(ids => ids.SequenceEqual(ExpectedAckIds)),
                10,
                ct))
            .Returns(Task.CompletedTask);
        subscriber
            .Setup(c => c.AcknowledgeAsync(
                subName,
                It.Is<IEnumerable<string>>(ids => ids.SequenceEqual(ExpectedAckIds)),
                ct))
            .Returns(Task.CompletedTask);

        var dlqPublisher = new Mock<PublisherServiceApiClient>(MockBehavior.Strict);
        dlqPublisher
            .Setup(c => c.PublishAsync(
                dlqTopic,
                It.IsAny<IEnumerable<PubsubMessage>>(),
                ct))
            .ReturnsAsync(
                new PublishResponse
                {
                    MessageIds =
                    {
                        "dlq-msg-1",
                    },
                });

        var source = new GoogleCloudPubSubMessageSource(
            "gcp-in",
            subName,
            subscriber.Object,
            ackDeadlineSeconds: 60,
            deadLetterTopicName: dlqTopic,
            deadLetterPublisher: dlqPublisher.Object);

        var leases = await source.ReceiveAsync(5, TimeSpan.FromSeconds(1), ct);
        leases.Should().ContainSingle();
        var lease = leases[0];
        lease.GetBodyAsUtf8String().Should().Be("""{"gcp":true}""");
        lease.MessageId.Should().Be("pm-1");
        lease.CorrelationId.Should().Be("corr-1");
        lease.Subject.Should().Be("file.uploaded");
        lease.PartitionKey.Should().Be("ord-1");
        lease.TraceParent.Should().Be("00-1111-2222-01");
        lease.DeliveryCount.Should().Be(2);

        await lease.RenewLockAsync(ct);
        await lease.AbandonAsync(TimeSpan.FromSeconds(10), cancellationToken: ct);
        await lease.DeadLetterAsync("invalid", "malformed", ct);

        subscriber.VerifyAll();
        dlqPublisher.VerifyAll();
    }

    [Fact]
    public async Task PublisherMapsMessageAndWrapsTransientGrpcErrorsAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var topicName = TopicName.FromProjectTopic("proj-1", "topic-1");
        IReadOnlyList<PubsubMessage>? captured = null;

        var publisherClient = new Mock<PublisherServiceApiClient>(MockBehavior.Strict);
        publisherClient
            .Setup(c => c.PublishAsync(topicName, It.IsAny<IEnumerable<PubsubMessage>>(), ct))
            .Callback<TopicName, IEnumerable<PubsubMessage>, CancellationToken>((
                _,
                msgs,
                _) => captured = msgs.ToList())
            .ReturnsAsync(
                new PublishResponse
                {
                    MessageIds =
                    {
                        "pub-1",
                    },
                });

        var publisher = new GoogleCloudPubSubMessagePublisher("gcp-out", topicName, publisherClient.Object);
        var msg = OutboundMessage.FromUtf8String(
            """{"ok":1}""",
            messageId: "m-1",
            correlationId: "c-1",
            subject: "evt",
            partitionKey: "key-1",
            traceParent: "00-aaaa-bbbb-01",
            headers: new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["x-a"] = "b",
            });

        await publisher.PublishAsync(msg, ct);

        captured.Should().NotBeNull();
        captured.Should().ContainSingle();
        var sent = captured[0];
        sent.Data.ToStringUtf8().Should().Be("""{"ok":1}""");
        sent.OrderingKey.Should().Be("key-1");
        sent.Attributes["x-a"].Should().Be("b");
        sent.Attributes[MessagingHeaderNames.MessageId].Should().Be("m-1");
        sent.Attributes[MessagingHeaderNames.TraceParent].Should().Be("00-aaaa-bbbb-01");

        publisherClient
            .Setup(c => c.PublishAsync(topicName, It.IsAny<IEnumerable<PubsubMessage>>(), ct))
            .ThrowsAsync(new RpcException(new Status(StatusCode.Unavailable, "down")));

        var act = async () => await publisher.PublishAsync(msg, ct);
        await act.Should().ThrowAsync<TransientBrokerException>();
    }
}
