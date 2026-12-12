using System;
using System.Collections.Generic;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using AwesomeAssertions;
using Azure.Core;
using Azure.Identity;
using Azure.Messaging.EventHubs;
using Azure.Messaging.EventHubs.Consumer;
using Azure.Messaging.EventHubs.Producer;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Moq;
using Xunit;

namespace AdaskoTheBeAsT.Messaging.AzureEventHubs.Test;

public sealed class AzureEventHubsAdditionalTests
{
    private const string DummyEhConnectionString =
        "Endpoint=sb://localhost.servicebus.windows.net/;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=dGVzdGtleQ==";

    private const string DummyStorageConnectionString = "UseDevelopmentStorage=true";

    [Fact]
    public async Task OptionsDefaultsCredentialFactoryAndConstructorsValidateAndDisposeAsync()
    {
        AzureEventHubsProvidersOptions.SectionName.Should().Be("Messaging:Azure");
        var providerOpts = new AzureEventHubsProvidersOptions();
        providerOpts.EventHubsSources.Should().BeEmpty();
        providerOpts.EventHubsPublishers.Should().BeEmpty();

        var pubDefaults = new AzureEventHubsPublisherOptions();
        pubDefaults.PublisherName.Should().Be("azure-eventhubs");
        pubDefaults.EventHubName.Should().BeEmpty();

        var srcDefaults = new AzureEventHubsSourceOptions();
        srcDefaults.SourceName.Should().Be("azure-eventhubs");
        srcDefaults.ConsumerGroup.Should().Be(EventHubConsumerClient.DefaultConsumerGroupName);
        srcDefaults.CheckpointBlobContainerName.Should().Be("messaging-eventhubs-checkpoints");
        srcDefaults.PrefetchCount.Should().Be(32);

        var explicitCred = new Mock<TokenCredential>(MockBehavior.Strict).Object;
        AzureEventHubsCredentialFactory.Create(explicitCred, managedIdentityClientId: null)
            .Should()
            .BeSameAs(explicitCred);
        AzureEventHubsCredentialFactory
            .Create(explicitCredential: null, "11111111-1111-1111-1111-111111111111")
            .Should()
            .BeOfType<ManagedIdentityCredential>();
        AzureEventHubsCredentialFactory.Create(explicitCredential: null, managedIdentityClientId: null)
            .Should()
            .BeOfType<DefaultAzureCredential>();

        // Publisher validation
        var missingPubName = () => new AzureEventHubsMessagePublisher(
            new AzureEventHubsPublisherOptions
            {
                PublisherName = " ",
                ConnectionString = DummyEhConnectionString,
                EventHubName = "hub",
            });
        missingPubName.Should().Throw<ArgumentException>();

        var missingPubConn = () => new AzureEventHubsMessagePublisher(
            new AzureEventHubsPublisherOptions
            {
                PublisherName = "p",
                EventHubName = "hub",
            });
        missingPubConn.Should().Throw<ArgumentException>();

        var missingPubHub = () => new AzureEventHubsMessagePublisher(
            new AzureEventHubsPublisherOptions
            {
                PublisherName = "p",
                ConnectionString = DummyEhConnectionString,
            });
        missingPubHub.Should().Throw<ArgumentException>();

        // Real local construction via connection string & via namespace + credential
        await using (var connPub = new AzureEventHubsMessagePublisher(
                         new AzureEventHubsPublisherOptions
                         {
                             PublisherName = " eh-conn ",
                             ConnectionString = DummyEhConnectionString,
                             EventHubName = "events",
                             UseWebSockets = true,
                         }))
        {
            connPub.PublisherName.Should().Be("eh-conn");
        }

        await using (var nsPub = new AzureEventHubsMessagePublisher(
                         new AzureEventHubsPublisherOptions
                         {
                             PublisherName = "eh-ns",
                             FullyQualifiedNamespace = "localhost.servicebus.windows.net",
                             EventHubName = "events",
                             Credential = explicitCred,
                         }))
        {
            nsPub.PublisherName.Should().Be("eh-ns");
        }

        // Source validation
        var missingSrcName = () => new AzureEventHubsMessageSource(
            new AzureEventHubsSourceOptions
            {
                SourceName = " ",
                ConnectionString = DummyEhConnectionString,
                EventHubName = "hub",
                CheckpointStorageConnectionString = DummyStorageConnectionString,
            });
        missingSrcName.Should().Throw<ArgumentException>();

        var missingSrcConn = () => new AzureEventHubsMessageSource(
            new AzureEventHubsSourceOptions
            {
                SourceName = "s",
                EventHubName = "hub",
                CheckpointStorageConnectionString = DummyStorageConnectionString,
            });
        missingSrcConn.Should().Throw<ArgumentException>();

        var missingSrcHub = () => new AzureEventHubsMessageSource(
            new AzureEventHubsSourceOptions
            {
                SourceName = "s",
                ConnectionString = DummyEhConnectionString,
                CheckpointStorageConnectionString = DummyStorageConnectionString,
            });
        missingSrcHub.Should().Throw<ArgumentException>();

        var missingCheckpoint = () => new AzureEventHubsMessageSource(
            new AzureEventHubsSourceOptions
            {
                SourceName = "s",
                ConnectionString = DummyEhConnectionString,
                EventHubName = "hub",
            });
        missingCheckpoint.Should().Throw<ArgumentException>();

        await using var validSrc = new AzureEventHubsMessageSource(
            new AzureEventHubsSourceOptions
            {
                SourceName = " eh-src ",
                ConnectionString = DummyEhConnectionString,
                EventHubName = "events",
                CheckpointStorageConnectionString = DummyStorageConnectionString,
            });
        validSrc.SourceName.Should().Be("eh-src");

        // Factory helpers for checkpoint container, processor, DLQ producer, and error callback
        var connOpts = new AzureEventHubsSourceOptions
        {
            SourceName = "s",
            ConnectionString = DummyEhConnectionString,
            EventHubName = "events",
            CheckpointStorageConnectionString = DummyStorageConnectionString,
            CheckpointBlobContainerName = " ",
            ConsumerGroup = " ",
            DeadLetterEventHubName = "events-dlq",
            UseWebSockets = true,
        };
        var connContainer = AzureEventHubsMessageSource.CreateCheckpointContainerClient(connOpts);
        connContainer.Name.Should().Be("messaging-eventhubs-checkpoints");
        var connProcessor = AzureEventHubsMessageSource.CreateProcessorClient(connOpts, connContainer);
        connProcessor.EventHubName.Should().Be("events");
        await using (var connDlq = AzureEventHubsMessageSource.CreateDeadLetterProducerClient(connOpts))
        {
            connDlq.EventHubName.Should().Be("events-dlq");
        }

        var nsOpts = new AzureEventHubsSourceOptions
        {
            SourceName = "s-ns",
            FullyQualifiedNamespace = "localhost.servicebus.windows.net",
            EventHubName = "events",
            CheckpointBlobContainerUri = "https://example.blob.core.windows.net/checkpoints",
            DeadLetterEventHubName = "events-dlq",
            Credential = explicitCred,
        };
        var nsContainer = AzureEventHubsMessageSource.CreateCheckpointContainerClient(nsOpts);
        nsContainer.Name.Should().Be("checkpoints");
        var nsProcessor = AzureEventHubsMessageSource.CreateProcessorClient(nsOpts, nsContainer);
        nsProcessor.EventHubName.Should().Be("events");
        await using (var nsDlq = AzureEventHubsMessageSource.CreateDeadLetterProducerClient(nsOpts))
        {
            nsDlq.EventHubName.Should().Be("events-dlq");
        }

        await AzureEventHubsMessageSource.OnProcessErrorAsync(
            new Azure.Messaging.EventHubs.Processor.ProcessErrorEventArgs(
                "0",
                "Processing",
                new InvalidOperationException("boom")));
    }

    [Fact]
    public async Task PublisherCoversInjectedClientPartitionFallbacksNonTransientErrorsAndDisposalAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        SendEventOptions? capturedOptions = null;
        EventData? capturedEvent = null;

        var producerMock = new Mock<EventHubProducerClient>(MockBehavior.Strict);
        producerMock
            .Setup(p => p.SendAsync(It.IsAny<IEnumerable<EventData>>(), It.IsAny<SendEventOptions>(), ct))
            .Callback<IEnumerable<EventData>, SendEventOptions, CancellationToken>((
                events,
                opts,
                _) =>
            {
                capturedOptions = opts;
                foreach (var ev in events)
                {
                    capturedEvent = ev;
                }
            })
            .Returns(Task.CompletedTask);

        await using var injectedPub = new AzureEventHubsMessagePublisher("eh-inj", producerMock.Object);
        await injectedPub.PublishAsync(
            OutboundMessage.FromUtf8String(
                "body",
                messageId: "m-1",
                correlationId: "corr-1",
                contentType: " ",
                traceState: "s=1"),
            ct);
        capturedOptions!.PartitionKey.Should().Be("corr-1");
        capturedEvent!.ContentType.Should().Be("application/json");
        capturedEvent.Properties[MessagingHeaderNames.TraceState].Should().Be("s=1");

        await injectedPub.PublishAsync(OutboundMessage.FromUtf8String("body2", messageId: "m-only"), ct);
        capturedOptions.PartitionKey.Should().Be("m-only");

        producerMock
            .Setup(p => p.SendAsync(It.IsAny<IEnumerable<EventData>>(), It.IsAny<SendEventOptions>(), ct))
            .ThrowsAsync(new EventHubsException(isTransient: false, "hub", "permanent"));
        var permanentAct = async () => await injectedPub.PublishAsync(OutboundMessage.FromUtf8String("body"), ct);
        await permanentAct.Should().ThrowAsync<EventHubsException>();

        Func<Task> disposedAct;
        await using (var temp = new AzureEventHubsMessagePublisher("eh-disp", producerMock.Object))
        {
            disposedAct = async () => await temp.PublishAsync(OutboundMessage.FromUtf8String("body"), ct);
        }

        await disposedAct.Should().ThrowAsync<ObjectDisposedException>();
    }

    [Fact]
    public async Task SourceCoversZeroMaxFallbackIdsCompleteTransientErrorsAndDisposalAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var checkpointed = 0;

        await using var source = new AzureEventHubsMessageSource("eh-edge", "orders");
        (await source.ReceiveAsync(0, TimeSpan.FromMilliseconds(20), ct)).Should().BeEmpty();

        await source.EnqueueForTestingAsync(
            partitionId: "3",
            sequenceNumber: 99,
            body: Encoding.UTF8.GetBytes("raw"),
            properties: new Dictionary<string, object>(StringComparer.OrdinalIgnoreCase)
            {
                [MessagingHeaderNames.TraceState] = "ts=9",
                ["num"] = 42,
            },
            messageId: null,
            checkpointAsync: _ =>
            {
                checkpointed++;
                return Task.CompletedTask;
            },
            cancellationToken: ct);

        await source.EnqueueForTestingAsync(
            partitionId: "4",
            sequenceNumber: 100,
            body: Encoding.UTF8.GetBytes("fail"),
            properties: null,
            messageId: "m-100",
            checkpointAsync: _ => throw new EventHubsException(isTransient: true, "orders", "transient"),
            cancellationToken: ct);

        var leases = await source.ReceiveAsync(5, TimeSpan.FromSeconds(1), ct);
        leases.Should().HaveCount(2);

        leases[0].DeliveryId.Should().Be("orders[3]@99");
        leases[0].PartitionKey.Should().Be("3");
        leases[0].TraceState.Should().Be("ts=9");
        leases[0].Headers["num"].Should().Be("42");
        await leases[0].CompleteAsync(ct);
        checkpointed.Should().Be(1);

        // DeadLetter without override still checkpoints
        await leases[0].DeadLetterAsync("bad", cancellationToken: ct);
        checkpointed.Should().Be(2);

        var transientCheckpointAct = async () => await leases[1].CompleteAsync(ct);
        await transientCheckpointAct.Should().ThrowAsync<TransientBrokerException>();

        Func<Task> disposedAct;
        await using (var temp = new AzureEventHubsMessageSource("eh-disp", "orders"))
        {
            disposedAct = async () => _ = await temp.ReceiveAsync(1, TimeSpan.FromMilliseconds(20), ct);
        }

        await disposedAct.Should().ThrowAsync<ObjectDisposedException>();
    }

    [Fact]
    public async Task ServiceCollectionExtensionsRegisterAllOverloadsAsync()
    {
        var config = new ConfigurationBuilder()
            .AddInMemoryCollection(
                new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase)
                {
                    ["Messaging:Azure:EventHubsSources:0:SourceName"] = "eh-src-cfg",
                    ["Messaging:Azure:EventHubsSources:0:ConnectionString"] = DummyEhConnectionString,
                    ["Messaging:Azure:EventHubsSources:0:EventHubName"] = "hub-1",
                    ["Messaging:Azure:EventHubsSources:0:CheckpointStorageConnectionString"] =
                        DummyStorageConnectionString,
                    ["Messaging:Azure:EventHubsPublishers:0:PublisherName"] = "eh-pub-cfg",
                    ["Messaging:Azure:EventHubsPublishers:0:ConnectionString"] = DummyEhConnectionString,
                    ["Messaging:Azure:EventHubsPublishers:0:EventHubName"] = "hub-2",
                })
            .Build();

        var services = new ServiceCollection();
        services.AddAzureEventHubsMessageSource(
            new AzureEventHubsSourceOptions
            {
                SourceName = "eh-src-direct",
                ConnectionString = DummyEhConnectionString,
                EventHubName = "hub-3",
                CheckpointStorageConnectionString = DummyStorageConnectionString,
            });
        services.AddAzureEventHubsMessageSource(opt =>
        {
            opt.SourceName = "eh-src-action";
            opt.ConnectionString = DummyEhConnectionString;
            opt.EventHubName = "hub-4";
            opt.CheckpointStorageConnectionString = DummyStorageConnectionString;
        });
        services.AddAzureEventHubsMessagePublisher(
            new AzureEventHubsPublisherOptions
            {
                PublisherName = "eh-pub-direct",
                ConnectionString = DummyEhConnectionString,
                EventHubName = "hub-5",
            });
        services.AddAzureEventHubsMessagePublisher(opt =>
        {
            opt.PublisherName = "eh-pub-action";
            opt.ConnectionString = DummyEhConnectionString;
            opt.EventHubName = "hub-6";
        });
        services.AddMessagingAzureEventHubs(config);

        await using var provider = services.BuildServiceProvider();
        provider.GetServices<IMessageSource>().Should().HaveCount(3);
        provider.GetServices<IMessagePublisher>().Should().HaveCount(3);
    }
}
