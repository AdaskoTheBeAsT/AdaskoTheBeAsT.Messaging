using System;
using System.Collections.Generic;
using System.IO;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using AdaskoTheBeAsT.Messaging.IntegrationTest.Shared;
using AwesomeAssertions;
using Azure.Messaging.ServiceBus;
using Reqnroll;
using Testcontainers.ServiceBus;
using Xunit;

#pragma warning disable IDISP003, IDISP006, IDISP013 // Reqnroll scenario step class manages Testcontainers lifecycle in IAsyncDisposable.

namespace AdaskoTheBeAsT.Messaging.AzureServiceBus.IntegrationTest.Steps;

[Binding]
[Scope(Feature = "AzureServiceBusMessaging")]
public sealed class AzureServiceBusMessagingSteps : IAsyncDisposable
{
    private const string InboundQueue = "messaging-in";
    private const string OutboundQueue = "messaging-out";

    private ServiceBusContainer? _container;
    private string _connectionString = string.Empty;

    private ContainerTestGuard.IntegrationPayload? _receivedPayload;
    private string? _receivedTraceParent;
    private ContainerTestGuard.IntegrationPayload? _outboundReceived;
    private string? _outboundTraceParent;

    [Given("a running Azure Service Bus emulator seeded with valid and poison messages")]
    public async Task GivenRunningServiceBusEmulatorAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var configPath = Path.Combine(AppContext.BaseDirectory, "servicebus-emulator-config.json");
        _container = new ServiceBusBuilder("mcr.microsoft.com/azure-messaging/servicebus-emulator:latest")
            .WithAcceptLicenseAgreement(acceptLicenseAgreement: true)
            .WithConfig(configPath)
            .Build();
        await _container.StartAsync(ct);

        _connectionString = _container.GetConnectionString();

        var inbound = ContainerTestGuard.CreateOutboundMessage(
            new ContainerTestGuard.IntegrationPayload("asb-1", "corr-asb-1", "inbound", 1),
            subject: "order.created",
            traceParent: "00-asb-trace-01",
            traceState: "vendor=asb");

        await using var client = new ServiceBusClient(_connectionString);
        await using var sender = client.CreateSender(InboundQueue);
        var validMsg = new ServiceBusMessage(inbound.Body)
        {
            MessageId = inbound.MessageId,
            CorrelationId = inbound.CorrelationId,
            Subject = inbound.Subject,
            ContentType = inbound.ContentType,
        };
        validMsg.ApplicationProperties[MessagingHeaderNames.TraceParent] = inbound.TraceParent!;
        await sender.SendMessageAsync(validMsg, ct);
        await sender.SendMessageAsync(
            new ServiceBusMessage("not-json-asb")
            {
                MessageId = "poison-asb",
            },
            ct);
    }

    [When(
        "I receive both Service Bus messages, complete the valid message, dead-letter the poison message, and publish an outbound message")]
    public async Task WhenIExerciseServiceBusAsync()
    {
        var ct = TestContext.Current.CancellationToken;

        await using (var source = new AzureServiceBusMessageSource(
                         new AzureServiceBusSourceOptions
                         {
                             SourceName = "asb-in",
                             ConnectionString = _connectionString,
                             QueueName = InboundQueue,
                         }))
        {
            var leases = new List<IMessageLease>();
            var deadline = DateTimeOffset.UtcNow.AddSeconds(20);
            while (leases.Count < 2
                   && DateTimeOffset.UtcNow < deadline)
            {
                var batch = await source.ReceiveAsync(2 - leases.Count, TimeSpan.FromSeconds(3), ct);
                leases.AddRange(batch);
            }

            leases.Should().HaveCount(2);
            IMessageLease? validLease = null;
            IMessageLease? poisonLease = null;
            foreach (var lease in leases)
            {
                if (lease.TryDeserializeJson(
                        ContainerTestGuard.IntegrationPayloadJsonContext.Default.IntegrationPayload,
                        out var parsed,
                        out _))
                {
                    validLease = lease;
                    _receivedPayload = parsed;
                }
                else
                {
                    poisonLease = lease;
                }
            }

            validLease.Should().NotBeNull();
            _receivedTraceParent = validLease.TraceParent;
            await validLease.RenewLockAsync(ct);
            await validLease.CompleteAsync(ct);

            poisonLease.Should().NotBeNull();
            await poisonLease.DeadLetterAsync("InvalidPayload", "Malformed JSON", ct);
        }

        var outbound = ContainerTestGuard.CreateOutboundMessage(
            new ContainerTestGuard.IntegrationPayload("asb-1", "corr-asb-1", "outbound", 2),
            subject: "order.processed",
            traceParent: "00-asb-trace-01",
            traceState: "st=asb");

        await using (var publisher = new AzureServiceBusMessagePublisher(
                         new AzureServiceBusPublisherOptions
                         {
                             PublisherName = "asb-out",
                             ConnectionString = _connectionString,
                             TopicOrQueueName = OutboundQueue,
                         }))
        {
            await publisher.PublishAsync(outbound, ct);
        }

        await using var verifyClient = new ServiceBusClient(_connectionString);
        await using var verifyReceiver = verifyClient.CreateReceiver(OutboundQueue);
        var received = await verifyReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(15), ct);
        received.Should().NotBeNull();
        _outboundReceived = ContainerTestGuard.DeserializePayload(received.Body.ToArray());
        if (received.ApplicationProperties.TryGetValue(MessagingHeaderNames.TraceParent, out var tp))
        {
            _outboundTraceParent = tp?.ToString();
        }

        await verifyReceiver.CompleteMessageAsync(received, ct);
    }

    [Then("the valid Service Bus message carries trace context and the outbound queue receives the published message")]
    public void ThenServiceBusResultsMatchExpectations()
    {
        _receivedPayload.Should().NotBeNull();
        _receivedPayload.Id.Should().Be("asb-1");
        _receivedTraceParent.Should().Be("00-asb-trace-01");

        _outboundReceived.Should().NotBeNull();
        _outboundReceived.Id.Should().Be("asb-1");
        _outboundReceived.Kind.Should().Be("outbound");
        _outboundTraceParent.Should().Be("00-asb-trace-01");
    }

    public async ValueTask DisposeAsync()
    {
        if (_container is not null)
        {
            await _container.DisposeAsync();
        }
    }
}
