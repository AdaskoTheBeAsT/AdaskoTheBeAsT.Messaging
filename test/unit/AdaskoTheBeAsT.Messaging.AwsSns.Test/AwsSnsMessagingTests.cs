using System;
using System.Collections.Generic;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;
using AwesomeAssertions;
using Moq;
using Xunit;

namespace AdaskoTheBeAsT.Messaging.AwsSns.Test;

public sealed class AwsSnsMessagingTests
{
    [Fact]
    public async Task PublishPopulatesSubjectAttributesFifoAndWrapsTransientErrorsAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        PublishRequest? captured = null;

        var sns = new Mock<IAmazonSimpleNotificationService>(MockBehavior.Strict);
        sns.Setup(c => c.PublishAsync(It.IsAny<PublishRequest>(), ct))
            .Callback<PublishRequest, CancellationToken>((
                r,
                _) => captured = r)
            .ReturnsAsync(
                new PublishResponse
                {
                    MessageId = "sns-1",
                });

        using var publisher = new AwsSnsMessagePublisher(
            "sns-out",
            "arn:aws:sns:us-east-1:000000000000:events.fifo",
            sns.Object);

        var msg = OutboundMessage.FromUtf8String(
            """{"alert":"high"}""",
            messageId: "m-22",
            correlationId: "c-22",
            subject: "alert.raised",
            partitionKey: "tenant-1",
            traceParent: "00-1111-2222-01",
            headers: new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["x-tier"] = "gold",
            });

        await publisher.PublishAsync(msg, ct);

        captured.Should().NotBeNull();
        captured.Subject.Should().Be("alert.raised");
        captured.Message.Should().Be("""{"alert":"high"}""");
        captured.MessageGroupId.Should().Be("tenant-1");
        captured.MessageDeduplicationId.Should().Be("m-22");
        captured.MessageAttributes["x-tier"].StringValue.Should().Be("gold");
        captured.MessageAttributes[MessagingHeaderNames.TraceParent].StringValue.Should().Be("00-1111-2222-01");

        sns.Setup(c => c.PublishAsync(It.IsAny<PublishRequest>(), ct))
            .ThrowsAsync(
                new AmazonSimpleNotificationServiceException("unavailable")
                {
                    StatusCode = HttpStatusCode.ServiceUnavailable,
                });

        var act = async () => await publisher.PublishAsync(msg, ct);
        await act.Should().ThrowAsync<TransientBrokerException>();
    }
}
