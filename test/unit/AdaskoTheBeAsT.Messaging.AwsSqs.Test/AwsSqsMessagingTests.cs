using System;
using System.Collections.Generic;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Amazon.SQS;
using Amazon.SQS.Model;
using AwesomeAssertions;
using Moq;
using Xunit;

namespace AdaskoTheBeAsT.Messaging.AwsSqs.Test;

public sealed class AwsSqsMessagingTests
{
    [Fact]
    public async Task ReceiveUnwrapsSnsEnvelopeAndSupportsFullLeaseLifecycleAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        const string queueUrl = "http://localhost:4566/000000000000/orders";
        const string dlqUrl = "http://localhost:4566/000000000000/orders-dlq";

        const string snsEnvelope = """
                                   {
                                     "Type": "Notification",
                                     "MessageId": "sns-id-1",
                                     "TopicArn": "arn:aws:sns:us-east-1:000000000000:orders",
                                     "Subject": "order.created",
                                     "Message": "{\"orderId\":123}",
                                     "MessageAttributes": {
                                       "traceparent": { "Type": "String", "Value": "00-aaaa-bbbb-01" },
                                       "correlation-id": { "Type": "String", "Value": "corr-123" }
                                     }
                                   }
                                   """;

        var sqs = new Mock<IAmazonSQS>(MockBehavior.Strict);
        sqs.Setup(c => c.ReceiveMessageAsync(It.IsAny<ReceiveMessageRequest>(), ct))
            .ReturnsAsync(
                new ReceiveMessageResponse
                {
                    Messages =
                    [
                        new Message
                        {
                            MessageId = "sqs-id-1",
                            ReceiptHandle = "rh-1",
                            Body = snsEnvelope,
                            Attributes = new Dictionary<string, string>(StringComparer.Ordinal)
                            {
                                ["ApproximateReceiveCount"] = "2",
                                ["MessageGroupId"] = "grp-1",
                            },
                        },
                    ],
                });

        sqs.Setup(c => c.ChangeMessageVisibilityAsync(
                It.Is<ChangeMessageVisibilityRequest>(r => r.ReceiptHandle == "rh-1" && r.VisibilityTimeout == 60),
                ct))
            .ReturnsAsync(new ChangeMessageVisibilityResponse());

        sqs.Setup(c => c.ChangeMessageVisibilityAsync(
                It.Is<ChangeMessageVisibilityRequest>(r => r.ReceiptHandle == "rh-1" && r.VisibilityTimeout == 5),
                ct))
            .ReturnsAsync(new ChangeMessageVisibilityResponse());

        sqs.Setup(c => c.SendMessageAsync(
                It.Is<SendMessageRequest>(r => r.QueueUrl == dlqUrl
                                               && r.MessageAttributes[MessagingHeaderNames.DeadLetterReason].StringValue
                                               == "invalid"),
                ct))
            .ReturnsAsync(new SendMessageResponse());

        sqs.Setup(c => c.DeleteMessageAsync(
                It.Is<DeleteMessageRequest>(r => r.QueueUrl == queueUrl && r.ReceiptHandle == "rh-1"),
                ct))
            .ReturnsAsync(new DeleteMessageResponse());

        using var source = new AwsSqsMessageSource(
            "sqs-in",
            queueUrl,
            sqs.Object,
            visibilityTimeoutSeconds: 60,
            deadLetterQueueUrl: dlqUrl,
            unwrapSnsEnvelope: true);

        var leases = await source.ReceiveAsync(5, TimeSpan.FromSeconds(1), ct);
        leases.Should().ContainSingle();
        var lease = leases[0];
        lease.GetBodyAsUtf8String().Should().Be("""{"orderId":123}""");
        lease.MessageId.Should().Be("sns-id-1");
        lease.CorrelationId.Should().Be("corr-123");
        lease.Subject.Should().Be("order.created");
        lease.PartitionKey.Should().Be("grp-1");
        lease.TraceParent.Should().Be("00-aaaa-bbbb-01");
        lease.DeliveryCount.Should().Be(2);

        await lease.RenewLockAsync(ct);
        await lease.AbandonAsync(TimeSpan.FromSeconds(5), cancellationToken: ct);
        await lease.DeadLetterAsync("invalid", "bad fields", ct);

        sqs.VerifyAll();
    }

    [Fact]
    public async Task PublisherSetsFifoGroupOnlyForFifoQueuesAndWrapsTransientErrorsAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        SendMessageRequest? stdReq = null;
        SendMessageRequest? fifoReq = null;

        var sqs = new Mock<IAmazonSQS>(MockBehavior.Strict);
        sqs.Setup(c => c.SendMessageAsync(
                It.Is<SendMessageRequest>(r => !r.QueueUrl.EndsWith(".fifo", StringComparison.Ordinal)),
                ct))
            .Callback<SendMessageRequest, CancellationToken>((
                r,
                _) => stdReq = r)
            .ReturnsAsync(new SendMessageResponse());
        sqs.Setup(c => c.SendMessageAsync(
                It.Is<SendMessageRequest>(r => r.QueueUrl.EndsWith(".fifo", StringComparison.Ordinal)),
                ct))
            .Callback<SendMessageRequest, CancellationToken>((
                r,
                _) => fifoReq = r)
            .ReturnsAsync(new SendMessageResponse());

        var msg = OutboundMessage.FromUtf8String(
            """{"ok":true}""",
            messageId: "m-1",
            partitionKey: "p-1");

        using var stdPub = new AwsSqsMessagePublisher("std", "http://localhost:4566/000/q", sqs.Object);
        await stdPub.PublishAsync(msg, ct);
        stdReq!.MessageGroupId.Should().BeNull();

        using var fifoPub = new AwsSqsMessagePublisher("fifo", "http://localhost:4566/000/q.fifo", sqs.Object);
        await fifoPub.PublishAsync(msg, ct);
        fifoReq!.MessageGroupId.Should().Be("p-1");
        fifoReq.MessageDeduplicationId.Should().Be("m-1");

        sqs.Setup(c => c.SendMessageAsync(It.IsAny<SendMessageRequest>(), ct))
            .ThrowsAsync(
                new AmazonSQSException("throttled")
                {
                    StatusCode = HttpStatusCode.TooManyRequests,
                });

        var act = async () => await stdPub.PublishAsync(msg, ct);
        await act.Should().ThrowAsync<TransientBrokerException>();
    }
}
