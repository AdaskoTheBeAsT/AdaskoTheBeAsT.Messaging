using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using AdaskoTheBeAsT.Messaging.IntegrationTest.Shared;
using AwesomeAssertions;
using Azure.Storage.Queues;
using Reqnroll;
using Testcontainers.Azurite;
using Xunit;

#pragma warning disable IDISP003, IDISP006, IDISP013 // Reqnroll scenario step class manages Testcontainers lifecycle in IAsyncDisposable.

namespace AdaskoTheBeAsT.Messaging.AzureStorageQueue.IntegrationTest.Steps;

[Binding]
[Scope(Feature = "AzureStorageQueueMessaging")]
public sealed class AzureStorageQueueMessagingSteps : IAsyncDisposable
{
    private const string InboundQueue = "messaging-in";
    private const string DlqQueue = "messaging-dlq";
    private const string OutboundQueue = "messaging-out";

    private AzuriteContainer? _container;
    private string _connectionString = string.Empty;
    private QueueClient? _dlqClient;
    private QueueClient? _outboundClient;

    private ContainerTestGuard.IntegrationPayload? _receivedPayload;
    private string? _dlqMessageText;
    private ContainerTestGuard.IntegrationPayload? _outboundReceived;

    [Given("a running Azurite Storage Queue container seeded with valid and poison messages")]
    public async Task GivenRunningAzuriteStorageQueueAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        _container = new AzuriteBuilder("mcr.microsoft.com/azure-storage/azurite:latest")
            .WithCommand("--skipApiVersionCheck")
            .Build();
        await _container.StartAsync(ct);

        _connectionString = _container.GetConnectionString();
        var inClient = new QueueClient(_connectionString, InboundQueue);
        _dlqClient = new QueueClient(_connectionString, DlqQueue);
        _outboundClient = new QueueClient(_connectionString, OutboundQueue);
        await inClient.CreateIfNotExistsAsync(cancellationToken: ct);
        await _dlqClient.CreateIfNotExistsAsync(cancellationToken: ct);
        await _outboundClient.CreateIfNotExistsAsync(cancellationToken: ct);

        var inbound = ContainerTestGuard.CreateOutboundMessage(
            new ContainerTestGuard.IntegrationPayload("asq-1", "corr-asq-1", "inbound", 1));

        await inClient.SendMessageAsync(inbound.GetBodyAsUtf8String(), ct);
        await inClient.SendMessageAsync("corrupt-payload", ct);
    }

    [When(
        "I receive both Storage Queue messages, renew lock and complete the valid message, dead-letter the poison message, and publish an outbound message")]
    public async Task WhenIExerciseAzureStorageQueueAsync()
    {
        var ct = TestContext.Current.CancellationToken;

        var source = new AzureStorageQueueMessageSource(
            new AzureStorageQueueSourceOptions
            {
                SourceName = "asq-in",
                ConnectionString = _connectionString,
                QueueName = InboundQueue,
                DeadLetterQueueName = DlqQueue,
                VisibilityTimeout = TimeSpan.FromSeconds(30),
            });

        var leases = new List<IMessageLease>();
        var deadline = DateTimeOffset.UtcNow.AddSeconds(15);
        while (leases.Count < 2
               && DateTimeOffset.UtcNow < deadline)
        {
            var batch = await source.ReceiveAsync(2 - leases.Count, TimeSpan.FromSeconds(2), ct);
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
        await validLease.RenewLockAsync(ct);
        await validLease.CompleteAsync(ct);
        await validLease.DisposeAsync();

        poisonLease.Should().NotBeNull();
        await poisonLease.DeadLetterAsync("InvalidPayload", "Bad JSON", ct);
        await poisonLease.DisposeAsync();

        var dlqMsg = await _dlqClient!.ReceiveMessageAsync(cancellationToken: ct);
        dlqMsg.Value.Should().NotBeNull();
        _dlqMessageText = dlqMsg.Value.MessageText;

        var publisher = new AzureStorageQueueMessagePublisher(
            new AzureStorageQueuePublisherOptions
            {
                PublisherName = "asq-out",
                ConnectionString = _connectionString,
                QueueName = OutboundQueue,
            });

        var outbound = ContainerTestGuard.CreateOutboundMessage(
            new ContainerTestGuard.IntegrationPayload("asq-1", "corr-asq-1", "outbound", 2));
        await publisher.PublishAsync(outbound, ct);

        var outMsg = await _outboundClient!.ReceiveMessageAsync(cancellationToken: ct);
        outMsg.Value.Should().NotBeNull();
        _outboundReceived = ContainerTestGuard.DeserializePayload(outMsg.Value.MessageText);
    }

    [Then(
        "the valid Storage Queue message matches, the DLQ queue holds the poison message, and the outbound queue holds the published message")]
    public void ThenAzureStorageQueueResultsMatchExpectations()
    {
        _receivedPayload.Should().NotBeNull();
        _receivedPayload.Id.Should().Be("asq-1");
        _dlqMessageText.Should().Be("corrupt-payload");

        _outboundReceived.Should().NotBeNull();
        _outboundReceived.Id.Should().Be("asq-1");
        _outboundReceived.Kind.Should().Be("outbound");
    }

    public async ValueTask DisposeAsync()
    {
        if (_container is not null)
        {
            await _container.DisposeAsync();
        }
    }
}
