using System;
using System.Collections.Generic;
using System.Text;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using AdaskoTheBeAsT.Messaging.IntegrationTest.Shared;
using AwesomeAssertions;
using RabbitMQ.Client;
using Reqnroll;
using Testcontainers.RabbitMq;
using Xunit;

#pragma warning disable IDISP003, IDISP006, IDISP013 // Reqnroll scenario step class manages Testcontainers and AMQP lifecycle in IAsyncDisposable.

namespace AdaskoTheBeAsT.Messaging.RabbitMq.IntegrationTest.Steps;

[Binding]
[Scope(Feature = "RabbitMqMessaging")]
public sealed class RabbitMqMessagingSteps : IAsyncDisposable
{
    private const string InboundQueue = "messaging.in";
    private const string DlxExchange = "messaging.dlx";
    private const string DlqQueue = "messaging.dlq";
    private const string OutboundExchange = "messaging.out";
    private const string OutboundQueue = "messaging.out.verify";

    private RabbitMqContainer? _container;
    private IConnection? _setupConnection;
    private IChannel? _setupChannel;
    private string _connectionString = string.Empty;

    private ContainerTestGuard.IntegrationPayload? _receivedPayload;
    private string? _receivedTraceParent;
    private ContainerTestGuard.IntegrationPayload? _outboundReceived;
    private string? _dlqPayload;

    [Given("a running RabbitMQ container with inbound, DLX, and outbound queues seeded with valid and poison messages")]
    public async Task GivenRunningRabbitMqContainerWithSeededQueuesAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        _container = new RabbitMqBuilder("rabbitmq:4.0-management").Build();
        await _container.StartAsync(ct);

        _connectionString = _container.GetConnectionString();
        var factory = new ConnectionFactory
        {
            Uri = new Uri(_connectionString),
        };
        _setupConnection = await factory.CreateConnectionAsync(ct);
        _setupChannel = await _setupConnection.CreateChannelAsync(cancellationToken: ct);

        await _setupChannel.QueueDeclareAsync(
            InboundQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            cancellationToken: ct);
        await _setupChannel.ExchangeDeclareAsync(
            DlxExchange,
            ExchangeType.Direct,
            durable: true,
            autoDelete: false,
            cancellationToken: ct);
        await _setupChannel.QueueDeclareAsync(
            DlqQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            cancellationToken: ct);
        await _setupChannel.QueueBindAsync(DlqQueue, DlxExchange, "dlq", cancellationToken: ct);

        await _setupChannel.ExchangeDeclareAsync(
            OutboundExchange,
            ExchangeType.Topic,
            durable: true,
            autoDelete: false,
            cancellationToken: ct);
        await _setupChannel.QueueDeclareAsync(
            OutboundQueue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            cancellationToken: ct);
        await _setupChannel.QueueBindAsync(OutboundQueue, OutboundExchange, "events.#", cancellationToken: ct);

        var inbound = ContainerTestGuard.CreateOutboundMessage(
            new ContainerTestGuard.IntegrationPayload("rmq-1", "corr-r-1", "inbound", 1),
            traceParent: "00-rmq-trace-01");

        var props = new BasicProperties
        {
            MessageId = inbound.MessageId,
            CorrelationId = inbound.CorrelationId,
            ContentType = inbound.ContentType,
            Headers = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                [MessagingHeaderNames.TraceParent] = "00-rmq-trace-01",
            },
        };
        await _setupChannel.BasicPublishAsync(
            exchange: string.Empty,
            routingKey: InboundQueue,
            mandatory: false,
            basicProperties: props,
            body: inbound.Body,
            cancellationToken: ct);

        await _setupChannel.BasicPublishAsync(
            exchange: string.Empty,
            routingKey: InboundQueue,
            mandatory: false,
            basicProperties: new BasicProperties
            {
                MessageId = "poison-rmq",
            },
            body: "invalid-json"u8.ToArray(),
            cancellationToken: ct);
    }

    [When(
        "I consume both RabbitMQ messages, ack the valid message, dead-letter the poison message, and publish an outbound message")]
    public async Task WhenIConsumeAndPublishRabbitMqAsync()
    {
        var ct = TestContext.Current.CancellationToken;

        await using (var source = new RabbitMqMessageSource(
                         new RabbitMqSourceOptions
                         {
                             SourceName = "rmq-in",
                             ConnectionString = _connectionString,
                             QueueName = InboundQueue,
                             DeadLetterExchange = DlxExchange,
                             DeadLetterRoutingKey = "dlq",
                         }))
        {
            var leases = new List<IMessageLease>();
            var deadline = DateTimeOffset.UtcNow.AddSeconds(20);
            while (leases.Count < 2
                   && DateTimeOffset.UtcNow < deadline)
            {
                var batch = await source.ReceiveAsync(2 - leases.Count, TimeSpan.FromSeconds(2), ct);
                leases.AddRange(batch);
            }

            leases.Should().HaveCount(2);
            _receivedPayload = ContainerTestGuard.DeserializePayload(leases[0].Body.Span);
            _receivedTraceParent = leases[0].TraceParent;
            await leases[0].CompleteAsync(ct);

            leases[1]
                .TryDeserializeJson(
                    ContainerTestGuard.IntegrationPayloadJsonContext.Default.IntegrationPayload,
                    out _,
                    out _)
                .Should()
                .BeFalse();
            await leases[1].DeadLetterAsync("InvalidPayload", "Bad JSON", ct);
        }

        var outbound = ContainerTestGuard.CreateOutboundMessage(
            new ContainerTestGuard.IntegrationPayload("rmq-1", "corr-r-1", "outbound", 2),
            subject: "order.shipped",
            traceParent: "00-rmq-trace-01",
            traceState: "st=r");

        await using (var publisher = new RabbitMqMessagePublisher(
                         new RabbitMqPublisherOptions
                         {
                             PublisherName = "rmq-out",
                             ConnectionString = _connectionString,
                             Exchange = OutboundExchange,
                             RoutingKey = "events.outbound",
                         }))
        {
            await publisher.PublishAsync(outbound, ct);
        }

        var outDelivery = await _setupChannel!.BasicGetAsync(OutboundQueue, autoAck: true, cancellationToken: ct);
        outDelivery.Should().NotBeNull();
        _outboundReceived = ContainerTestGuard.DeserializePayload(outDelivery.Body.ToArray());

        var dlqDelivery = await _setupChannel.BasicGetAsync(DlqQueue, autoAck: true, cancellationToken: ct);
        dlqDelivery.Should().NotBeNull();
        _dlqPayload = Encoding.UTF8.GetString(dlqDelivery.Body.ToArray());
    }

    [Then(
        "the valid RabbitMQ message carries trace context and both outbound and DLQ queues contain expected messages")]
    public void ThenRabbitMqResultsMatchExpectations()
    {
        _receivedPayload.Should().NotBeNull();
        _receivedPayload.Id.Should().Be("rmq-1");
        _receivedTraceParent.Should().Be("00-rmq-trace-01");

        _outboundReceived.Should().NotBeNull();
        _outboundReceived.Id.Should().Be("rmq-1");
        _outboundReceived.Kind.Should().Be("outbound");

        _dlqPayload.Should().Be("invalid-json");
    }

    public async ValueTask DisposeAsync()
    {
        if (_setupChannel is not null)
        {
            await _setupChannel.DisposeAsync();
        }

        if (_setupConnection is not null)
        {
            await _setupConnection.DisposeAsync();
        }

        if (_container is not null)
        {
            await _container.DisposeAsync();
        }
    }
}
