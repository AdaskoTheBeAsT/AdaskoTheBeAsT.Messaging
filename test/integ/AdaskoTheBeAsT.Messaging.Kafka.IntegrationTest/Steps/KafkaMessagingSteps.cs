using System;
using System.Collections.Generic;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using AdaskoTheBeAsT.Messaging.IntegrationTest.Shared;
using AwesomeAssertions;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Reqnroll;
using Testcontainers.Kafka;
using Xunit;

#pragma warning disable IDISP003, IDISP006, IDISP013 // Reqnroll scenario step class manages Testcontainers lifecycle in IAsyncDisposable.

namespace AdaskoTheBeAsT.Messaging.Kafka.IntegrationTest.Steps;

[Binding]
[Scope(Feature = "KafkaMessaging")]
public sealed class KafkaMessagingSteps : IAsyncDisposable
{
    private const string InboundTopic = "messaging-in";
    private const string OutboundTopic = "messaging-out";
    private const string DlqTopic = "messaging-dlq";

    private KafkaContainer? _container;
    private string _bootstrap = string.Empty;

    private ContainerTestGuard.IntegrationPayload? _receivedPayload;
    private string? _receivedTraceParent;
    private ContainerTestGuard.IntegrationPayload? _outboundReceived;
    private string? _dlqPayload;

    [Given(
        "a running Kafka container with inbound, outbound, and dead-letter topics seeded with valid and poison messages")]
    public async Task GivenRunningKafkaContainerWithSeededTopicsAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        _container = new KafkaBuilder("confluentinc/cp-kafka:7.9.0").Build();
        await _container.StartAsync(ct);

        _bootstrap = _container.GetBootstrapAddress();

        using (var admin = new AdminClientBuilder(
                   new AdminClientConfig
                   {
                       BootstrapServers = _bootstrap,
                   }).Build())
        {
            await admin.CreateTopicsAsync(
            [
                new TopicSpecification
                {
                    Name = InboundTopic,
                    NumPartitions = 1,
                    ReplicationFactor = 1,
                },
                new TopicSpecification
                {
                    Name = OutboundTopic,
                    NumPartitions = 1,
                    ReplicationFactor = 1,
                },
                new TopicSpecification
                {
                    Name = DlqTopic,
                    NumPartitions = 1,
                    ReplicationFactor = 1,
                },
            ]);
        }

        var inbound = ContainerTestGuard.CreateOutboundMessage(
            new ContainerTestGuard.IntegrationPayload("kafka-1", "corr-k-1", "inbound", 1),
            traceParent: "00-kafka-trace-01");

        using var producer = new ProducerBuilder<string, byte[]>(
            new ProducerConfig
            {
                BootstrapServers = _bootstrap,
            }).Build();

        await producer.ProduceAsync(
            InboundTopic,
            new Message<string, byte[]>
            {
                Key = "kafka-1",
                Value = inbound.Body.ToArray(),
                Headers = new Headers
                {
                    {
                        MessagingHeaderNames.TraceParent, Encoding.UTF8.GetBytes("00-kafka-trace-01")
                    },
                },
            },
            ct);
        await producer.ProduceAsync(
            InboundTopic,
            new Message<string, byte[]>
            {
                Key = "poison-1",
                Value = "not-valid-json"u8.ToArray(),
            },
            ct);
        producer.Flush(TimeSpan.FromSeconds(5));
    }

    [When(
        "I consume both Kafka messages, complete the valid message, dead-letter the poison message, and publish an outbound message")]
    public async Task WhenIConsumeAndPublishKafkaAsync()
    {
        var ct = TestContext.Current.CancellationToken;

        using (var source = new KafkaMessageSource(
                   new KafkaSourceOptions
                   {
                       SourceName = "kafka-in",
                       BootstrapServers = _bootstrap,
                       Topic = InboundTopic,
                       GroupId = "messaging-integ-group",
                       DeadLetterTopic = DlqTopic,
                       AutoOffsetReset = AutoOffsetReset.Earliest,
                   }))
        {
            var received = new List<IMessageLease>();
            var deadline = DateTimeOffset.UtcNow.AddSeconds(30);
            while (received.Count < 2
                   && DateTimeOffset.UtcNow < deadline)
            {
                var batch = await source.ReceiveAsync(2 - received.Count, TimeSpan.FromSeconds(2), ct);
                received.AddRange(batch);
            }

            received.Should().HaveCount(2);

            _receivedPayload = ContainerTestGuard.DeserializePayload(received[0].Body.Span);
            _receivedTraceParent = received[0].TraceParent;
            await received[0].CompleteAsync(ct);

            received[1]
                .TryDeserializeJson(
                    ContainerTestGuard.IntegrationPayloadJsonContext.Default.IntegrationPayload,
                    out _,
                    out _)
                .Should()
                .BeFalse();
            await received[1].DeadLetterAsync("InvalidPayload", "Malformed JSON", ct);
        }

        var outbound = ContainerTestGuard.CreateOutboundMessage(
            new ContainerTestGuard.IntegrationPayload("kafka-1", "corr-k-1", "outbound", 2),
            subject: "kafka.done",
            partitionKey: "kafka-1",
            traceParent: "00-kafka-trace-01",
            traceState: "st=1");

        using (var publisher = new KafkaMessagePublisher(
                   new KafkaPublisherOptions
                   {
                       PublisherName = "kafka-out",
                       BootstrapServers = _bootstrap,
                       Topic = OutboundTopic,
                   }))
        {
            await publisher.PublishAsync(outbound, ct);
        }

        var outMsg = ConsumeSingle(_bootstrap, OutboundTopic, "verify-outbound", ct);
        outMsg.Should().NotBeNull();
        _outboundReceived = ContainerTestGuard.DeserializePayload(outMsg.Message.Value);

        var dlqMsg = ConsumeSingle(_bootstrap, DlqTopic, "verify-dlq", ct);
        dlqMsg.Should().NotBeNull();
        _dlqPayload = Encoding.UTF8.GetString(dlqMsg.Message.Value);
    }

    [Then("the valid Kafka message carries trace context and both outbound and DLQ topics contain expected messages")]
    public void ThenKafkaResultsMatchExpectations()
    {
        _receivedPayload.Should().NotBeNull();
        _receivedPayload.Id.Should().Be("kafka-1");
        _receivedTraceParent.Should().Be("00-kafka-trace-01");

        _outboundReceived.Should().NotBeNull();
        _outboundReceived.Id.Should().Be("kafka-1");
        _outboundReceived.Kind.Should().Be("outbound");

        _dlqPayload.Should().Be("not-valid-json");
    }

    public async ValueTask DisposeAsync()
    {
        if (_container is not null)
        {
            await _container.DisposeAsync();
        }
    }

    private static ConsumeResult<string, byte[]>? ConsumeSingle(
        string bootstrap,
        string topic,
        string groupId,
        CancellationToken ct)
    {
        using var consumer = new ConsumerBuilder<string, byte[]>(
            new ConsumerConfig
            {
                BootstrapServers = bootstrap,
                GroupId = groupId,
                AutoOffsetReset = AutoOffsetReset.Earliest,
            }).Build();
        consumer.Subscribe(topic);
        var deadline = DateTimeOffset.UtcNow.AddSeconds(20);
        while (DateTimeOffset.UtcNow < deadline)
        {
            ct.ThrowIfCancellationRequested();
            var cr = consumer.Consume(TimeSpan.FromMilliseconds(500));
            if (cr is { Message: not null })
            {
                return cr;
            }
        }

        return null;
    }
}
