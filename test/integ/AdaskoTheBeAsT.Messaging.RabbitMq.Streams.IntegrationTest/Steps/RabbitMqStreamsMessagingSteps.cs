using System;
using System.Buffers;
using System.Collections.Generic;
using System.Net;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using AdaskoTheBeAsT.Messaging.IntegrationTest.Shared;
using AwesomeAssertions;
using DotNet.Testcontainers.Builders;
using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.AMQP;
using RabbitMQ.Stream.Client.Reliable;
using Reqnroll;
using Testcontainers.RabbitMq;
using Xunit;

#pragma warning disable IDISP003, IDISP006, IDISP013 // Reqnroll scenario step class manages Testcontainers and StreamSystem lifecycle in IAsyncDisposable.

namespace AdaskoTheBeAsT.Messaging.RabbitMq.Streams.IntegrationTest.Steps;

[Binding]
[Scope(Feature = "RabbitMqStreamsMessaging")]
public sealed class RabbitMqStreamsMessagingSteps : IAsyncDisposable
{
    private const string InboundStream = "messaging-in-stream";
    private const string OutboundStream = "messaging-out-stream";
    private const string DlqStream = "messaging-dlq-stream";

    private RabbitMqContainer? _container;
    private StreamSystem? _system;
    private string _host = string.Empty;
    private int _streamPort;

    private ContainerTestGuard.IntegrationPayload? _receivedPayload;
    private string? _receivedTraceParent;
    private ContainerTestGuard.IntegrationPayload? _outboundReceived;
    private string? _dlqPayload;

    [Given(
        "a running RabbitMQ Streams container with inbound, outbound, and dead-letter streams seeded with valid and poison messages")]
    public async Task GivenRunningRabbitMqStreamsContainerAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var container = new RabbitMqBuilder("rabbitmq:4.0-alpine")
            .WithPortBinding(5552, assignRandomHostPort: true)
            .WithResourceMapping(
                Encoding.UTF8.GetBytes("[rabbitmq_stream].\n"),
                FilePath.Of("/etc/rabbitmq/enabled_plugins"))
            .WithWaitStrategy(Wait.ForUnixContainer().UntilInternalTcpPortIsAvailable(5552))
            .Build();
        _container = container;
        await container.StartAsync(ct);

        _host = container.Hostname;
        _streamPort = container.GetMappedPublicPort(5552);

        var endpoint = IPAddress.TryParse(_host, out var ip)
            ? (EndPoint)new IPEndPoint(ip, _streamPort)
            : new DnsEndPoint(_host, _streamPort);

        var system = await StreamSystem.Create(
            new StreamSystemConfig
            {
                Endpoints = [endpoint],
                UserName = RabbitMqBuilder.DefaultUsername,
                Password = RabbitMqBuilder.DefaultPassword,
                AddressResolver = new AddressResolver(endpoint),
            });
        _system = system;

        await system.CreateStream(new StreamSpec(InboundStream));
        await system.CreateStream(new StreamSpec(OutboundStream));
        await system.CreateStream(new StreamSpec(DlqStream));

        await SeedStreamMessagesAsync(system, ct);
    }

    [When(
        "I consume both stream messages, complete the valid message, dead-letter the poison message, and publish an outbound stream message")]
    public async Task WhenIConsumeAndPublishRabbitMqStreamsAsync()
    {
        var ct = TestContext.Current.CancellationToken;

        await using (var source = new RabbitMqStreamsMessageSource(
                         new RabbitMqStreamsSourceOptions
                         {
                             SourceName = "streams-in",
                             HostName = _host,
                             Port = _streamPort,
                             UserName = RabbitMqBuilder.DefaultUsername,
                             Password = RabbitMqBuilder.DefaultPassword,
                             ResolveToConfiguredEndpoint = true,
                             Stream = InboundStream,
                             ConsumerName = "messaging-integ-consumer",
                             DeadLetterStream = DlqStream,
                             StartFromFirst = true,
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
            new ContainerTestGuard.IntegrationPayload("streams-1", "corr-s-1", "outbound", 2),
            subject: "stream.done",
            traceParent: "00-stream-trace-01",
            traceState: "st=s");

        await using (var publisher = new RabbitMqStreamsMessagePublisher(
                         new RabbitMqStreamsPublisherOptions
                         {
                             PublisherName = "streams-out",
                             HostName = _host,
                             Port = _streamPort,
                             UserName = RabbitMqBuilder.DefaultUsername,
                             Password = RabbitMqBuilder.DefaultPassword,
                             ResolveToConfiguredEndpoint = true,
                             Stream = OutboundStream,
                         }))
        {
            await publisher.PublishAsync(outbound, ct);
        }

        var outBytes = await ReadFirstStreamMessageAsync(_system!, OutboundStream, ct);
        _outboundReceived = ContainerTestGuard.DeserializePayload(outBytes);

        var dlqBytes = await ReadFirstStreamMessageAsync(_system!, DlqStream, ct);
        _dlqPayload = Encoding.UTF8.GetString(dlqBytes);
    }

    [Then("the valid stream message carries trace context and both outbound and DLQ streams contain expected messages")]
    public void ThenRabbitMqStreamsResultsMatchExpectations()
    {
        _receivedPayload.Should().NotBeNull();
        _receivedPayload.Id.Should().Be("streams-1");
        _receivedTraceParent.Should().Be("00-stream-trace-01");

        _outboundReceived.Should().NotBeNull();
        _outboundReceived.Id.Should().Be("streams-1");
        _outboundReceived.Kind.Should().Be("outbound");

        _dlqPayload.Should().Be("bad-stream-json");
    }

    public async ValueTask DisposeAsync()
    {
        if (_system is not null)
        {
            await _system.Close();
            await _system.DisposeAsync();
        }

        if (_container is not null)
        {
            await _container.DisposeAsync();
        }
    }

    private static async Task SeedStreamMessagesAsync(
        StreamSystem system,
        CancellationToken ct)
    {
        var inbound = ContainerTestGuard.CreateOutboundMessage(
            new ContainerTestGuard.IntegrationPayload("streams-1", "corr-s-1", "inbound", 1),
            traceParent: "00-stream-trace-01");

        var confirmCount = 0;
        var confirmedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var seedProducer = await Producer.Create(
            new ProducerConfig(system, InboundStream)
            {
                ConfirmationHandler = conf =>
                {
                    if (conf.Status == ConfirmationStatus.Confirmed
                        && Interlocked.Increment(ref confirmCount) >= 2)
                    {
                        confirmedTcs.TrySetResult();
                    }

                    return Task.CompletedTask;
                },
            });

        var validMsg = new Message(inbound.Body.ToArray())
        {
            Properties = new Properties
            {
                MessageId = inbound.MessageId,
            },
            ApplicationProperties = new ApplicationProperties
            {
                [MessagingHeaderNames.TraceParent] = "00-stream-trace-01",
            },
        };
        await seedProducer.Send(validMsg);
        await seedProducer.Send(new Message("bad-stream-json"u8.ToArray()));
        await confirmedTcs.Task.WaitAsync(TimeSpan.FromSeconds(15), ct);
        await seedProducer.Close();
    }

    private static async Task<byte[]> ReadFirstStreamMessageAsync(
        StreamSystem system,
        string streamName,
        CancellationToken ct)
    {
        var tcs = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);
        var consumer = await Consumer.Create(
            new ConsumerConfig(system, streamName)
            {
                OffsetSpec = default(OffsetTypeFirst),
                MessageHandler = (
                    _,
                    _,
                    _,
                    msg) =>
                {
                    var data = msg.Data.Contents;
                    var bytes = new byte[data.Length];
                    data.CopyTo(bytes);
                    tcs.TrySetResult(bytes);
                    return Task.CompletedTask;
                },
            });

        try
        {
            return await tcs.Task.WaitAsync(TimeSpan.FromSeconds(15), ct);
        }
        finally
        {
            await consumer.Close();
        }
    }
}
