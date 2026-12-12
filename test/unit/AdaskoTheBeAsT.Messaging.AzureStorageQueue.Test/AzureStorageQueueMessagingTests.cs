using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using AwesomeAssertions;
using Azure;
using Azure.Storage.Queues;
using Azure.Storage.Queues.Models;
using Moq;
using Xunit;

namespace AdaskoTheBeAsT.Messaging.AzureStorageQueue.Test;

public sealed class AzureStorageQueueMessagingTests
{
    [Fact]
    public async Task ReceiveRenewCompleteAndDeadLetterWithBase64DecodingAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var base64Text = Convert.ToBase64String(Encoding.UTF8.GetBytes("""{"event":"queued"}"""));
        var queueMsg = QueuesModelFactory.QueueMessage(
            messageId: "qmsg-1",
            popReceipt: "pop-1",
            body: BinaryData.FromString(base64Text),
            dequeueCount: 3);

        var rawResponseMock = new Mock<Response>(MockBehavior.Strict);
        rawResponseMock.Setup(r => r.Dispose());
        var rawResponse = rawResponseMock.Object;
        var queueClient = new Mock<QueueClient>(MockBehavior.Strict);
        var dlqClient = new Mock<QueueClient>(MockBehavior.Strict);

        queueClient
            .Setup(c => c.ReceiveMessagesAsync(4, TimeSpan.FromSeconds(60), ct))
            .ReturnsAsync(
                Response.FromValue(
                    new[]
                    {
                        queueMsg,
                    },
                    rawResponse));
        queueClient
            .Setup(c => c.UpdateMessageAsync("qmsg-1", "pop-1", (string?)null, TimeSpan.FromSeconds(60), ct))
            .ReturnsAsync(
                Response.FromValue(
                    QueuesModelFactory.UpdateReceipt("pop-2", DateTimeOffset.UtcNow.AddSeconds(60)),
                    rawResponse));
        dlqClient
            .Setup(c => c.SendMessageAsync(base64Text, ct))
            .ReturnsAsync(
                Response.FromValue(
                    QueuesModelFactory.SendReceipt(
                        "dlq-1",
                        DateTimeOffset.UtcNow,
                        DateTimeOffset.UtcNow.AddDays(1),
                        "p",
                        DateTimeOffset.UtcNow),
                    rawResponse));
        queueClient
            .Setup(c => c.DeleteMessageAsync("qmsg-1", "pop-2", ct))
            .ReturnsAsync(rawResponse);

        var source = new AzureStorageQueueMessageSource(
            "asq-in",
            queueClient.Object,
            dlqClient.Object,
            base64DecodePayload: true);

        var leases = await source.ReceiveAsync(4, TimeSpan.FromSeconds(1), ct);
        leases.Should().ContainSingle();
        var lease = leases[0];
        lease.DeliveryId.Should().Be("qmsg-1");
        lease.DeliveryCount.Should().Be(3);
        lease.GetBodyAsUtf8String().Should().Be("""{"event":"queued"}""");

        await lease.RenewLockAsync(ct);
        await lease.DeadLetterAsync("poison", "bad payload", ct);

        queueClient.VerifyAll();
        dlqClient.VerifyAll();
    }

    [Fact]
    public async Task PublisherEncodesAndWrapsTransientRequestFailedExceptionAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        string? capturedPayload = null;
        var rawResponseMock = new Mock<Response>(MockBehavior.Strict);
        rawResponseMock.Setup(r => r.Dispose());
        var rawResponse = rawResponseMock.Object;

        var queueClient = new Mock<QueueClient>(MockBehavior.Strict);
        queueClient
            .Setup(c => c.SendMessageAsync(It.IsAny<string>(), visibilityTimeout: null, TimeSpan.FromMinutes(5), ct))
            .Callback<string, TimeSpan?, TimeSpan?, CancellationToken>((
                p,
                _,
                _,
                _) => capturedPayload = p)
            .ReturnsAsync(
                Response.FromValue(
                    QueuesModelFactory.SendReceipt(
                        "id-1",
                        DateTimeOffset.UtcNow,
                        DateTimeOffset.UtcNow.AddMinutes(5),
                        "p",
                        DateTimeOffset.UtcNow),
                    rawResponse));

        var publisher = new AzureStorageQueueMessagePublisher(
            "asq-out",
            queueClient.Object,
            TimeSpan.FromMinutes(5),
            base64EncodePayload: true);

        var msg = OutboundMessage.FromUtf8String("hello-queue", messageId: "m-1");
        await publisher.PublishAsync(msg, ct);
        capturedPayload.Should().Be(Convert.ToBase64String(Encoding.UTF8.GetBytes("hello-queue")));

        queueClient
            .Setup(c => c.SendMessageAsync(It.IsAny<string>(), visibilityTimeout: null, TimeSpan.FromMinutes(5), ct))
            .ThrowsAsync(new RequestFailedException(503, "Service Unavailable"));

        var act = async () => await publisher.PublishAsync(msg, ct);
        await act.Should().ThrowAsync<TransientBrokerException>();
    }
}
