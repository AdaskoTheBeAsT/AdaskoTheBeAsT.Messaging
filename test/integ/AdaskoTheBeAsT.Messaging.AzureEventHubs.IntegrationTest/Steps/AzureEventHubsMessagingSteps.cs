using System;
using System.Collections.Generic;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using AdaskoTheBeAsT.Messaging.IntegrationTest.Shared;
using AwesomeAssertions;
using Azure.Messaging.EventHubs;
using Azure.Messaging.EventHubs.Consumer;
using Azure.Messaging.EventHubs.Producer;
using Azure.Storage.Blobs;
using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Networks;
using Reqnroll;
using Testcontainers.Azurite;
using Testcontainers.EventHubs;
using Xunit;

#pragma warning disable IDISP003, IDISP006, IDISP013 // Reqnroll scenario step class manages Testcontainers lifecycle in IAsyncDisposable.

namespace AdaskoTheBeAsT.Messaging.AzureEventHubs.IntegrationTest.Steps;

[Binding]
[Scope(Feature = "AzureEventHubsMessaging")]
public sealed class AzureEventHubsMessagingSteps : IAsyncDisposable
{
    private const string InboundHub = "messaging-in";
    private const string OutboundHub = "messaging-out";
    private const string DlqHub = "messaging-dlq";
    private const string ConsumerGroup = "messaging-worker";
    private const string CheckpointContainerName = "messaging-eh-checkpoints";

    private INetwork? _network;
    private AzuriteContainer? _azuriteContainer;
    private EventHubsContainer? _eventHubsContainer;
    private string _ehConnectionString = string.Empty;
    private string _azuriteConnectionString = string.Empty;

    private ContainerTestGuard.IntegrationPayload? _receivedPayload;
    private string? _receivedTraceParent;
    private ContainerTestGuard.IntegrationPayload? _outboundReceived;
    private string? _dlqPayload;

    [Given(
        "a running Azure Event Hubs emulator backed by Azurite checkpoint storage seeded with valid and poison events")]
    public async Task GivenRunningEventHubsEmulatorAsync()
    {
        var ct = TestContext.Current.CancellationToken;

        _network = new NetworkBuilder().Build();
        await _network.CreateAsync(ct);

        _azuriteContainer = new AzuriteBuilder("mcr.microsoft.com/azure-storage/azurite:latest")
            .WithCommand("--skipApiVersionCheck")
            .WithNetwork(_network)
            .WithNetworkAliases("azurite")
            .Build();
        await _azuriteContainer.StartAsync(ct);

        var ehConfig = EventHubsServiceConfiguration.Create()
            .WithEntity(InboundHub, partitionCount: 1, ConsumerGroup)
            .WithEntity(OutboundHub, partitionCount: 1)
            .WithEntity(DlqHub, partitionCount: 1);

        _eventHubsContainer = new EventHubsBuilder("mcr.microsoft.com/azure-messaging/eventhubs-emulator:latest")
            .WithAcceptLicenseAgreement(acceptLicenseAgreement: true)
            .WithAzuriteContainer(_network, _azuriteContainer, "azurite")
            .WithConfigurationBuilder(ehConfig)
            .Build();
        await _eventHubsContainer.StartAsync(ct);

        _ehConnectionString = _eventHubsContainer.GetConnectionString();
        _azuriteConnectionString = _azuriteContainer.GetConnectionString();

        var checkpointClient = new BlobContainerClient(_azuriteConnectionString, CheckpointContainerName);
        await checkpointClient.CreateIfNotExistsAsync(cancellationToken: ct);

        var inbound = ContainerTestGuard.CreateOutboundMessage(
            new ContainerTestGuard.IntegrationPayload("eh-1", "corr-eh-1", "inbound", 1),
            traceParent: "00-eh-trace-01");

        await using var producer = new EventHubProducerClient(_ehConnectionString, InboundHub);
        var validEvent = new EventData(inbound.Body)
        {
            MessageId = inbound.MessageId,
            CorrelationId = inbound.CorrelationId,
            ContentType = inbound.ContentType,
        };
        validEvent.Properties[MessagingHeaderNames.TraceParent] = inbound.TraceParent!;
        await producer.SendAsync([validEvent, new EventData("bad-eh-json"u8.ToArray())], ct);
    }

    [When(
        "I consume both Event Hubs events, checkpoint the valid event, dead-letter the poison event, and publish an outbound event")]
    public async Task WhenIExerciseEventHubsAsync()
    {
        var ct = TestContext.Current.CancellationToken;

        await using (var source = new AzureEventHubsMessageSource(
                         new AzureEventHubsSourceOptions
                         {
                             SourceName = "eh-in",
                             ConnectionString = _ehConnectionString,
                             EventHubName = InboundHub,
                             ConsumerGroup = ConsumerGroup,
                             CheckpointStorageConnectionString = _azuriteConnectionString,
                             CheckpointBlobContainerName = CheckpointContainerName,
                             DeadLetterEventHubName = DlqHub,
                         }))
        {
            var leases = new List<IMessageLease>();
            var deadline = DateTimeOffset.UtcNow.AddSeconds(30);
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
            new ContainerTestGuard.IntegrationPayload("eh-1", "corr-eh-1", "outbound", 2),
            subject: "telemetry.done",
            traceParent: "00-eh-trace-01",
            traceState: "st=eh");

        await using (var publisher = new AzureEventHubsMessagePublisher(
                         new AzureEventHubsPublisherOptions
                         {
                             PublisherName = "eh-out",
                             ConnectionString = _ehConnectionString,
                             EventHubName = OutboundHub,
                         }))
        {
            await publisher.PublishAsync(outbound, ct);
        }

        var outboundBytes = await ReadFirstEventAsync(_ehConnectionString, OutboundHub, ct);
        _outboundReceived = ContainerTestGuard.DeserializePayload(outboundBytes);

        var dlqBytes = await ReadFirstEventAsync(_ehConnectionString, DlqHub, ct);
        _dlqPayload = Encoding.UTF8.GetString(dlqBytes);
    }

    [Then("the valid Event Hubs event carries trace context and both outbound and DLQ hubs contain expected events")]
    public void ThenEventHubsResultsMatchExpectations()
    {
        _receivedPayload.Should().NotBeNull();
        _receivedPayload.Id.Should().Be("eh-1");
        _receivedTraceParent.Should().Be("00-eh-trace-01");

        _outboundReceived.Should().NotBeNull();
        _outboundReceived.Id.Should().Be("eh-1");
        _outboundReceived.Kind.Should().Be("outbound");

        _dlqPayload.Should().Be("bad-eh-json");
    }

    public async ValueTask DisposeAsync()
    {
        if (_eventHubsContainer is not null)
        {
            await _eventHubsContainer.DisposeAsync();
        }

        if (_azuriteContainer is not null)
        {
            await _azuriteContainer.DisposeAsync();
        }

        if (_network is not null)
        {
            await _network.DisposeAsync();
        }
    }

    private static async Task<byte[]> ReadFirstEventAsync(
        string connectionString,
        string hubName,
        CancellationToken ct)
    {
        await using var consumer = new EventHubConsumerClient(
            EventHubConsumerClient.DefaultConsumerGroupName,
            connectionString,
            hubName);
        using var readCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        readCts.CancelAfter(TimeSpan.FromSeconds(20));

        await foreach (var ev in consumer.ReadEventsAsync(
                           startReadingAtEarliestEvent: true,
                           cancellationToken: readCts.Token))
        {
            if (ev.Data is not null)
            {
                return ev.Data.EventBody.ToArray();
            }
        }

        throw new InvalidOperationException($"No event received from hub '{hubName}'.");
    }
}
