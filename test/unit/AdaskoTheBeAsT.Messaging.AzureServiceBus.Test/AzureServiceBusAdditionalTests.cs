using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using AwesomeAssertions;
using Azure.Core;
using Azure.Identity;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Moq;
using Xunit;

namespace AdaskoTheBeAsT.Messaging.AzureServiceBus.Test;

public sealed class AzureServiceBusAdditionalTests
{
    private const string DummySbConnectionString =
        "Endpoint=sb://localhost.servicebus.windows.net/;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=dGVzdGtleQ==";

    [Fact]
    public async Task OptionsCredentialFactoryAndConstructorsValidateAndDisposeAsync()
    {
        AzureServiceBusProvidersOptions.SectionName.Should().Be("Messaging:Azure");
        var providerOpts = new AzureServiceBusProvidersOptions();
        providerOpts.ServiceBusSources.Should().BeEmpty();
        providerOpts.ServiceBusPublishers.Should().BeEmpty();

        var explicitCred = new Mock<TokenCredential>(MockBehavior.Strict).Object;
        AzureServiceBusCredentialFactory.Create(explicitCred, managedIdentityClientId: null)
            .Should()
            .BeSameAs(explicitCred);
        AzureServiceBusCredentialFactory
            .Create(explicitCredential: null, "11111111-1111-1111-1111-111111111111")
            .Should()
            .BeOfType<ManagedIdentityCredential>();
        AzureServiceBusCredentialFactory.Create(explicitCredential: null, managedIdentityClientId: null)
            .Should()
            .BeOfType<DefaultAzureCredential>();

        var missingSrcConn = () => new AzureServiceBusMessageSource(
            new AzureServiceBusSourceOptions
            {
                SourceName = "sb-src",
                QueueName = "q1",
            });
        missingSrcConn.Should().Throw<ArgumentException>();

        var missingPubName = () => new AzureServiceBusMessagePublisher(
            new AzureServiceBusPublisherOptions
            {
                PublisherName = " ",
                TopicOrQueueName = "q1",
                ConnectionString = DummySbConnectionString,
            });
        missingPubName.Should().Throw<ArgumentException>();

        var missingPubConn = () => new AzureServiceBusMessagePublisher(
            new AzureServiceBusPublisherOptions
            {
                PublisherName = "sb-pub",
                TopicOrQueueName = "q1",
            });
        missingPubConn.Should().Throw<ArgumentException>();

        await using (var connSrc = new AzureServiceBusMessageSource(
                         new AzureServiceBusSourceOptions
                         {
                             SourceName = " sb-q ",
                             QueueName = "orders",
                             ConnectionString = DummySbConnectionString,
                             FallbackRenewInterval = TimeSpan.Zero,
                         }))
        {
            connSrc.SourceName.Should().Be("sb-q");
        }

        await using (var subSrc = new AzureServiceBusMessageSource(
                         new AzureServiceBusSourceOptions
                         {
                             SourceName = "sb-sub",
                             TopicName = "events",
                             SubscriptionName = "worker",
                             FullyQualifiedNamespace = "localhost.servicebus.windows.net",
                             Credential = explicitCred,
                         }))
        {
            subSrc.SourceName.Should().Be("sb-sub");
        }

        await using (var connPub = new AzureServiceBusMessagePublisher(
                         new AzureServiceBusPublisherOptions
                         {
                             PublisherName = " sb-pub ",
                             TopicOrQueueName = "orders",
                             ConnectionString = DummySbConnectionString,
                         }))
        {
            connPub.PublisherName.Should().Be("sb-pub");
        }

        await using (var nsPub = new AzureServiceBusMessagePublisher(
                         new AzureServiceBusPublisherOptions
                         {
                             PublisherName = "sb-pub-ns",
                             TopicOrQueueName = "orders",
                             FullyQualifiedNamespace = "localhost.servicebus.windows.net",
                             Credential = explicitCred,
                         }))
        {
            nsPub.PublisherName.Should().Be("sb-pub-ns");
        }
    }

    [Fact]
    public async Task SourceAndPublisherCoverFallbacksTransientErrorsAndDisposalAsync()
    {
        var ct = TestContext.Current.CancellationToken;

        var msgWithSession = ServiceBusModelFactory.ServiceBusReceivedMessage(
            body: BinaryData.FromString("payload"),
            messageId: string.Empty,
            sessionId: "sess-1",
            properties: new Dictionary<string, object>(StringComparer.Ordinal)
            {
                ["int-prop"] = 7,
            },
            deliveryCount: 0,
            lockedUntil: DateTimeOffset.UtcNow.AddSeconds(2),
            sequenceNumber: 55);

#pragma warning disable MA0176 // Readable constant Guid literal in unit test.
        var explicitLockToken = Guid.Parse("11111111-1111-1111-1111-111111111111");
#pragma warning restore MA0176
        var msgWithMessageId = ServiceBusModelFactory.ServiceBusReceivedMessage(
            body: BinaryData.FromString("payload2"),
            messageId: "mid-2",
            lockTokenGuid: explicitLockToken,
            lockedUntil: DateTimeOffset.UtcNow.AddSeconds(90));

        var receiver = new Mock<ServiceBusReceiver>(MockBehavior.Strict);
        receiver
            .Setup(r => r.ReceiveMessagesAsync(1, TimeSpan.FromSeconds(1), ct))
            .ReturnsAsync([]);
        receiver
            .Setup(r => r.ReceiveMessagesAsync(2, TimeSpan.FromSeconds(1), ct))
            .ReturnsAsync([msgWithSession, msgWithMessageId]);

        await using var source = new AzureServiceBusMessageSource(
            "sb-edge",
            receiver.Object,
            fallbackRenewInterval: TimeSpan.FromSeconds(15));

        (await source.ReceiveAsync(0, TimeSpan.FromSeconds(1), ct)).Should().BeEmpty();

        var leases = await source.ReceiveAsync(2, TimeSpan.FromSeconds(1), ct);
        leases.Should().HaveCount(2);

        leases[0].DeliveryId.Should().Be(Guid.Empty.ToString());
        leases[0].MessageId.Should().BeNull();
        leases[0].DeliveryCount.Should().Be(1);
        leases[0].PartitionKey.Should().Be("sess-1");
        leases[0].RecommendedRenewInterval.Should().Be(TimeSpan.FromSeconds(15));
        leases[0].Headers["int-prop"].Should().Be("7");

        leases[1].DeliveryId.Should().Be(explicitLockToken.ToString());
        leases[1].MessageId.Should().Be("mid-2");
        leases[1].PartitionKey.Should().BeNull();
        leases[1].RecommendedRenewInterval.Should().BeGreaterThan(TimeSpan.FromSeconds(15));

        // Transient error wrapping across receive & lease operations
        var transientEx = new ServiceBusException("busy", ServiceBusFailureReason.ServiceBusy);
        receiver
            .Setup(r => r.ReceiveMessagesAsync(It.IsAny<int>(), It.IsAny<TimeSpan?>(), ct))
            .ThrowsAsync(transientEx);
        var recvTransient = async () => await source.ReceiveAsync(1, TimeSpan.FromSeconds(1), ct);
        await recvTransient.Should().ThrowAsync<TransientBrokerException>();

        receiver.Setup(r => r.RenewMessageLockAsync(msgWithSession, ct)).ThrowsAsync(transientEx);
        var renewTransient = async () => await leases[0].RenewLockAsync(ct);
        await renewTransient.Should().ThrowAsync<TransientBrokerException>();

        receiver.Setup(r => r.CompleteMessageAsync(msgWithSession, ct)).ThrowsAsync(transientEx);
        var completeTransient = async () => await leases[0].CompleteAsync(ct);
        await completeTransient.Should().ThrowAsync<TransientBrokerException>();

        receiver
            .Setup(r => r.AbandonMessageAsync(msgWithSession, propertiesToModify: null, ct))
            .ThrowsAsync(transientEx);
        var abandonTransient = async () => await leases[0].AbandonAsync(cancellationToken: ct);
        await abandonTransient.Should().ThrowAsync<TransientBrokerException>();

        receiver
            .Setup(r => r.DeadLetterMessageAsync(msgWithSession, "reason", deadLetterErrorDescription: null, ct))
            .ThrowsAsync(transientEx);
        var dlqTransient = async () => await leases[0].DeadLetterAsync("reason", cancellationToken: ct);
        await dlqTransient.Should().ThrowAsync<TransientBrokerException>();

        await leases[0].DisposeAsync();
        await leases[1].DisposeAsync();

        Func<Task> disposedSrcAct;
        await using (var tempSrc = new AzureServiceBusMessageSource("sb-disp", receiver.Object))
        {
            disposedSrcAct = async () => _ = await tempSrc.ReceiveAsync(1, TimeSpan.FromSeconds(1), ct);
        }

        await disposedSrcAct.Should().ThrowAsync<ObjectDisposedException>();

        var sender = new Mock<ServiceBusSender>(MockBehavior.Strict);
        Func<Task> disposedPubAct;
        await using (var tempPub = new AzureServiceBusMessagePublisher("sb-pdisp", sender.Object))
        {
            disposedPubAct = async () => await tempPub.PublishAsync(OutboundMessage.FromUtf8String("x"), ct);
        }

        await disposedPubAct.Should().ThrowAsync<ObjectDisposedException>();
    }

    [Fact]
    public async Task ServiceCollectionExtensionsRegisterAllOverloadsAsync()
    {
        var config = new ConfigurationBuilder()
            .AddInMemoryCollection(
                new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase)
                {
                    ["Messaging:Azure:ServiceBusSources:0:SourceName"] = "sb-src-cfg",
                    ["Messaging:Azure:ServiceBusSources:0:QueueName"] = "q-1",
                    ["Messaging:Azure:ServiceBusSources:0:ConnectionString"] = DummySbConnectionString,
                    ["Messaging:Azure:ServiceBusPublishers:0:PublisherName"] = "sb-pub-cfg",
                    ["Messaging:Azure:ServiceBusPublishers:0:TopicOrQueueName"] = "q-2",
                    ["Messaging:Azure:ServiceBusPublishers:0:ConnectionString"] = DummySbConnectionString,
                })
            .Build();

        var services = new ServiceCollection();
        services.AddAzureServiceBusMessageSource(
            new AzureServiceBusSourceOptions
            {
                SourceName = "sb-src-direct",
                QueueName = "q-3",
                ConnectionString = DummySbConnectionString,
            });
        services.AddAzureServiceBusMessageSource(opt =>
        {
            opt.SourceName = "sb-src-action";
            opt.QueueName = "q-4";
            opt.ConnectionString = DummySbConnectionString;
        });
        services.AddAzureServiceBusMessagePublisher(
            new AzureServiceBusPublisherOptions
            {
                PublisherName = "sb-pub-direct",
                TopicOrQueueName = "q-5",
                ConnectionString = DummySbConnectionString,
            });
        services.AddAzureServiceBusMessagePublisher(opt =>
        {
            opt.PublisherName = "sb-pub-action";
            opt.TopicOrQueueName = "q-6";
            opt.ConnectionString = DummySbConnectionString;
        });
        services.AddMessagingAzureServiceBus(config);

        await using var provider = services.BuildServiceProvider();
        provider.GetServices<IMessageSource>().Should().HaveCount(3);
        provider.GetServices<IMessagePublisher>().Should().HaveCount(3);
    }
}
