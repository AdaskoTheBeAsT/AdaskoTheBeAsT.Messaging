using System;
using System.Collections.Generic;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using AwesomeAssertions;
using Confluent.Kafka;
using Moq;
using Xunit;

namespace AdaskoTheBeAsT.Messaging.Kafka.Test;

public sealed class KafkaMessagingTests
{
    [Fact]
    public async Task SourceConsumesSeeksCommitsAndDeadLettersAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var headers = new Headers
        {
            {
                MessagingHeaderNames.MessageId, Encoding.UTF8.GetBytes("km-1")
            },
            {
                MessagingHeaderNames.CorrelationId, Encoding.UTF8.GetBytes("kc-1")
            },
            {
                MessagingHeaderNames.Subject, Encoding.UTF8.GetBytes("job.new")
            },
            {
                MessagingHeaderNames.TraceParent, Encoding.UTF8.GetBytes("00-1111-2222-01")
            },
        };

        var consumeResult = new ConsumeResult<string, byte[]>
        {
            Topic = "jobs",
            Partition = new Partition(0),
            Offset = new Offset(7),
            Message = new Message<string, byte[]>
            {
                Key = "pk-7",
                Value = Encoding.UTF8.GetBytes("""{"kafka":true}"""),
                Headers = headers,
            },
        };

        var call = 0;
        var consumer = new Mock<IConsumer<string, byte[]>>(MockBehavior.Strict);
        consumer
            .Setup(c => c.Consume(It.IsAny<TimeSpan>()))
            .Returns(() => call++ < 2 ? consumeResult : null!);
        consumer.Setup(c => c.Seek(consumeResult.TopicPartitionOffset));
        consumer.Setup(c => c.Commit(consumeResult));

        Message<string, byte[]>? dlqProduced = null;
        var dlqProducer = new Mock<IProducer<string, byte[]>>(MockBehavior.Strict);
        dlqProducer
            .Setup(p => p.ProduceAsync("jobs-dlq", It.IsAny<Message<string, byte[]>>(), ct))
            .Callback<string, Message<string, byte[]>, CancellationToken>((
                _,
                m,
                _) => dlqProduced = m)
            .ReturnsAsync(new DeliveryResult<string, byte[]>());

        using var source = new KafkaMessageSource("kafka-in", consumer.Object, "jobs-dlq", dlqProducer.Object);

        var first = await source.ReceiveAsync(1, TimeSpan.FromMilliseconds(50), ct);
        first.Should().ContainSingle();
        first[0].DeliveryId.Should().Be("jobs[0]@7");
        first[0].DeliveryCount.Should().Be(1);
        first[0].MessageId.Should().Be("km-1");
        first[0].CorrelationId.Should().Be("kc-1");
        first[0].Subject.Should().Be("job.new");
        first[0].PartitionKey.Should().Be("pk-7");
        first[0].TraceParent.Should().Be("00-1111-2222-01");
        await first[0].AbandonAsync(cancellationToken: ct);

        var second = await source.ReceiveAsync(1, TimeSpan.FromMilliseconds(50), ct);
        second.Should().ContainSingle();
        second[0].DeliveryCount.Should().Be(2);
        await second[0].DeadLetterAsync("poison", "bad schema", ct);

        dlqProduced.Should().NotBeNull();
        KafkaConfigHelper.ExtractHeaders(dlqProduced.Headers)[MessagingHeaderNames.DeadLetterReason]
            .Should()
            .Be("poison");
        consumer.Verify(c => c.Seek(consumeResult.TopicPartitionOffset), Times.Once);
        consumer.Verify(c => c.Commit(consumeResult), Times.Once);
    }

    [Fact]
    public async Task PublisherProducesKeyHeadersAndWrapsTransientErrorsAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        Message<string, byte[]>? sent = null;

        var producer = new Mock<IProducer<string, byte[]>>(MockBehavior.Strict);
        producer
            .Setup(p => p.ProduceAsync("events", It.IsAny<Message<string, byte[]>>(), ct))
            .Callback<string, Message<string, byte[]>, CancellationToken>((
                _,
                m,
                _) => sent = m)
            .ReturnsAsync(new DeliveryResult<string, byte[]>());

        using var publisher = new KafkaMessagePublisher("kafka-out", "events", producer.Object);
        var msg = OutboundMessage.FromUtf8String(
            """{"k":1}""",
            messageId: "m-1",
            correlationId: "c-1",
            partitionKey: "p-1",
            traceParent: "00-aaaa-bbbb-01",
            headers: new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["x-k"] = "v",
            });

        await publisher.PublishAsync(msg, ct);

        sent.Should().NotBeNull();
        sent.Key.Should().Be("p-1");
        Encoding.UTF8.GetString(sent.Value).Should().Be("""{"k":1}""");
        var extracted = KafkaConfigHelper.ExtractHeaders(sent.Headers);
        extracted["x-k"].Should().Be("v");
        extracted[MessagingHeaderNames.TraceParent].Should().Be("00-aaaa-bbbb-01");

        producer
            .Setup(p => p.ProduceAsync("events", It.IsAny<Message<string, byte[]>>(), ct))
            .ThrowsAsync(
                new ProduceException<string, byte[]>(
                    new Error(ErrorCode.Local_MsgTimedOut, "timed out"),
                    new DeliveryResult<string, byte[]>()));

        var act = async () => await publisher.PublishAsync(msg, ct);
        await act.Should().ThrowAsync<TransientBrokerException>();
    }
}
