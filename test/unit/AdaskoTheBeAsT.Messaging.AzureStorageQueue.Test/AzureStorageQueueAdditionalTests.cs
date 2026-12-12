using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using AwesomeAssertions;
using Azure;
using Azure.Core;
using Azure.Identity;
using Azure.Storage.Queues;
using Azure.Storage.Queues.Models;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Moq;
using Xunit;

namespace AdaskoTheBeAsT.Messaging.AzureStorageQueue.Test;

public sealed class AzureStorageQueueAdditionalTests
{
    private const string DummyStorageConnectionString = "UseDevelopmentStorage=true";

    [Fact]
    public void OptionsCredentialFactoryAndConstructorsValidateCleanly()
    {
        AzureStorageQueueProvidersOptions.SectionName.Should().Be("Messaging:Azure");
        var providerOpts = new AzureStorageQueueProvidersOptions();
        providerOpts.StorageQueueSources.Should().BeEmpty();
        providerOpts.StorageQueuePublishers.Should().BeEmpty();

        var srcDefaults = new AzureStorageQueueSourceOptions();
        srcDefaults.SourceName.Should().Be("azure-storage-queue");
        srcDefaults.VisibilityTimeout.Should().Be(TimeSpan.FromSeconds(60));
        srcDefaults.RenewInterval.Should().Be(TimeSpan.FromSeconds(20));

        var pubDefaults = new AzureStorageQueuePublisherOptions();
        pubDefaults.PublisherName.Should().Be("azure-storage-queue");

        var explicitCred = new Mock<TokenCredential>(MockBehavior.Strict).Object;
        AzureStorageQueueCredentialFactory.Create(explicitCred, managedIdentityClientId: null)
            .Should()
            .BeSameAs(explicitCred);
        AzureStorageQueueCredentialFactory
            .Create(explicitCredential: null, "11111111-1111-1111-1111-111111111111")
            .Should()
            .BeOfType<ManagedIdentityCredential>();
        AzureStorageQueueCredentialFactory.Create(explicitCredential: null, managedIdentityClientId: null)
            .Should()
            .BeOfType<DefaultAzureCredential>();

        AzureStorageQueueCredentialFactory.IsTransientStatusCode(408).Should().BeTrue();
        AzureStorageQueueCredentialFactory.IsTransientStatusCode(429).Should().BeTrue();
        AzureStorageQueueCredentialFactory.IsTransientStatusCode(500).Should().BeTrue();
        AzureStorageQueueCredentialFactory.IsTransientStatusCode(400).Should().BeFalse();

        var missingPubName = () => new AzureStorageQueueMessagePublisher(
            new AzureStorageQueuePublisherOptions
            {
                PublisherName = " ",
                ConnectionString = DummyStorageConnectionString,
                QueueName = "q1",
            });
        missingPubName.Should().Throw<ArgumentException>();

        var missingPubTarget = () => new AzureStorageQueueMessagePublisher(
            new AzureStorageQueuePublisherOptions
            {
                PublisherName = "p",
            });
        missingPubTarget.Should().Throw<ArgumentException>();

        var connPub = new AzureStorageQueueMessagePublisher(
            new AzureStorageQueuePublisherOptions
            {
                PublisherName = " asq-conn ",
                ConnectionString = DummyStorageConnectionString,
                QueueName = "orders",
            });
        connPub.PublisherName.Should().Be("asq-conn");

        var uriPub = new AzureStorageQueueMessagePublisher(
            new AzureStorageQueuePublisherOptions
            {
                PublisherName = "asq-uri",
                QueueUri = "https://example.queue.core.windows.net/orders",
                Credential = explicitCred,
            });
        uriPub.PublisherName.Should().Be("asq-uri");

        var missingSrcName = () => new AzureStorageQueueMessageSource(
            new AzureStorageQueueSourceOptions
            {
                SourceName = " ",
                ConnectionString = DummyStorageConnectionString,
                QueueName = "q1",
            });
        missingSrcName.Should().Throw<ArgumentException>();

        var missingSrcTarget = () => new AzureStorageQueueMessageSource(
            new AzureStorageQueueSourceOptions
            {
                SourceName = "s",
            });
        missingSrcTarget.Should().Throw<ArgumentException>();

        var connSrc = new AzureStorageQueueMessageSource(
            new AzureStorageQueueSourceOptions
            {
                SourceName = " asq-src ",
                ConnectionString = DummyStorageConnectionString,
                QueueName = "orders",
                DeadLetterQueueName = "orders-dlq",
            });
        connSrc.SourceName.Should().Be("asq-src");

        var uriSrc = new AzureStorageQueueMessageSource(
            new AzureStorageQueueSourceOptions
            {
                SourceName = "asq-uri-src",
                QueueUri = "https://example.queue.core.windows.net/orders",
                DeadLetterQueueUri = "https://example.queue.core.windows.net/orders-dlq",
                Credential = explicitCred,
            });
        uriSrc.SourceName.Should().Be("asq-uri-src");
    }

    [Fact]
    public async Task SourceAndPublisherCoverRawTextInvalidBase64LeaseOpsAndTransientErrorsAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var rawResponseMock = new Mock<Response>(MockBehavior.Strict);
        rawResponseMock.Setup(r => r.Dispose());
        var rawResponse = rawResponseMock.Object;

        var queueClient = new Mock<QueueClient>(MockBehavior.Strict);
        var plainMsg = QueuesModelFactory.QueueMessage(
            messageId: "m-1",
            popReceipt: "p-1",
            body: BinaryData.FromString("not-valid-base64!!!"),
            dequeueCount: 1);

        queueClient
            .Setup(c => c.ReceiveMessagesAsync(1, TimeSpan.FromSeconds(60), ct))
            .ReturnsAsync(Response.FromValue(Array.Empty<QueueMessage>(), rawResponse));
        queueClient
            .Setup(c => c.ReceiveMessagesAsync(2, TimeSpan.FromSeconds(60), ct))
            .ReturnsAsync(
                Response.FromValue(
                    new[]
                    {
                        plainMsg,
                    },
                    rawResponse));
        queueClient
            .Setup(c => c.UpdateMessageAsync("m-1", "p-1", (string?)null, TimeSpan.FromSeconds(5), ct))
            .ReturnsAsync(
                Response.FromValue(
                    QueuesModelFactory.UpdateReceipt("p-2", DateTimeOffset.UtcNow.AddSeconds(5)),
                    rawResponse));
        queueClient
            .Setup(c => c.DeleteMessageAsync("m-1", "p-2", ct))
            .ReturnsAsync(rawResponse);

        var source = new AzureStorageQueueMessageSource(
            "asq-edge",
            queueClient.Object,
            base64DecodePayload: true);

        (await source.ReceiveAsync(1, TimeSpan.Zero, ct)).Should().BeEmpty();

        var leases = await source.ReceiveAsync(2, TimeSpan.Zero, ct);
        leases.Should().ContainSingle();
        var lease = leases[0];
        lease.GetBodyAsUtf8String().Should().Be("not-valid-base64!!!");
        lease.MessageId.Should().Be("m-1");
        lease.CorrelationId.Should().BeNull();
        lease.Subject.Should().BeNull();
        lease.ContentType.Should().BeNull();
        lease.PartitionKey.Should().BeNull();
        lease.Headers.Should().BeEmpty();
        lease.TraceParent.Should().BeNull();
        lease.TraceState.Should().BeNull();
        lease.RecommendedRenewInterval.Should().Be(TimeSpan.FromSeconds(20));

        await lease.AbandonAsync(TimeSpan.FromSeconds(5), cancellationToken: ct);
        await lease.CompleteAsync(ct);
        await lease.DeadLetterAsync("poison", cancellationToken: ct);
        await lease.DisposeAsync();

        // Raw non-base64 source path
        var rawSource = new AzureStorageQueueMessageSource(
            "asq-raw",
            queueClient.Object,
            base64DecodePayload: false);
        var rawLeases = await rawSource.ReceiveAsync(2, TimeSpan.Zero, ct);
        rawLeases.Should().ContainSingle();
        rawLeases[0].GetBodyAsUtf8String().Should().Be("not-valid-base64!!!");

        // Transient error wrapping on receive, renew, abandon, complete, dead-letter
        var transientEx = new RequestFailedException(429, "Too Many Requests");
        queueClient
            .Setup(c => c.ReceiveMessagesAsync(It.IsAny<int>(), It.IsAny<TimeSpan?>(), ct))
            .ThrowsAsync(transientEx);
        var recvTransient = async () => await source.ReceiveAsync(1, TimeSpan.Zero, ct);
        await recvTransient.Should().ThrowAsync<TransientBrokerException>();

        queueClient
            .Setup(c => c.UpdateMessageAsync(
                It.IsAny<string>(),
                It.IsAny<string>(),
                It.IsAny<string?>(),
                It.IsAny<TimeSpan>(),
                ct))
            .ThrowsAsync(transientEx);
        var renewTransient = async () => await rawLeases[0].RenewLockAsync(ct);
        await renewTransient.Should().ThrowAsync<TransientBrokerException>();
        var abandonTransient = async () => await rawLeases[0].AbandonAsync(cancellationToken: ct);
        await abandonTransient.Should().ThrowAsync<TransientBrokerException>();

        queueClient
            .Setup(c => c.DeleteMessageAsync(It.IsAny<string>(), It.IsAny<string>(), ct))
            .ThrowsAsync(transientEx);
        var completeTransient = async () => await rawLeases[0].CompleteAsync(ct);
        await completeTransient.Should().ThrowAsync<TransientBrokerException>();
        var dlqTransient = async () => await rawLeases[0].DeadLetterAsync("reason", cancellationToken: ct);
        await dlqTransient.Should().ThrowAsync<TransientBrokerException>();

        // Publisher non-base64 + permanent error
        string? capturedBody = null;
        queueClient
            .Setup(c => c.SendMessageAsync(It.IsAny<string>(), visibilityTimeout: null, timeToLive: null, ct))
            .Callback<string, TimeSpan?, TimeSpan?, CancellationToken>((
                b,
                _,
                _,
                _) => capturedBody = b)
            .ReturnsAsync(
                Response.FromValue(
                    QueuesModelFactory.SendReceipt(
                        "id-2",
                        DateTimeOffset.UtcNow,
                        DateTimeOffset.UtcNow.AddDays(1),
                        "p",
                        DateTimeOffset.UtcNow),
                    rawResponse));

        var pub = new AzureStorageQueueMessagePublisher("asq-plain", queueClient.Object);
        await pub.PublishAsync(OutboundMessage.FromUtf8String("plain"), ct);
        capturedBody.Should().Be("plain");

        queueClient
            .Setup(c => c.SendMessageAsync(It.IsAny<string>(), visibilityTimeout: null, timeToLive: null, ct))
            .ThrowsAsync(new RequestFailedException(400, "Bad Request"));
        var permanentPub = async () => await pub.PublishAsync(OutboundMessage.FromUtf8String("plain"), ct);
        await permanentPub.Should().ThrowAsync<RequestFailedException>();
    }

    [Fact]
    public void ServiceCollectionExtensionsRegisterAllOverloads()
    {
        var config = new ConfigurationBuilder()
            .AddInMemoryCollection(
                new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase)
                {
                    ["Messaging:Azure:StorageQueueSources:0:SourceName"] = "asq-src-cfg",
                    ["Messaging:Azure:StorageQueueSources:0:ConnectionString"] = DummyStorageConnectionString,
                    ["Messaging:Azure:StorageQueueSources:0:QueueName"] = "q-1",
                    ["Messaging:Azure:StorageQueuePublishers:0:PublisherName"] = "asq-pub-cfg",
                    ["Messaging:Azure:StorageQueuePublishers:0:ConnectionString"] = DummyStorageConnectionString,
                    ["Messaging:Azure:StorageQueuePublishers:0:QueueName"] = "q-2",
                })
            .Build();

        var services = new ServiceCollection();
        services.AddAzureStorageQueueMessageSource(
            new AzureStorageQueueSourceOptions
            {
                SourceName = "asq-src-direct",
                ConnectionString = DummyStorageConnectionString,
                QueueName = "q-3",
            });
        services.AddAzureStorageQueueMessageSource(opt =>
        {
            opt.SourceName = "asq-src-action";
            opt.ConnectionString = DummyStorageConnectionString;
            opt.QueueName = "q-4";
        });
        services.AddAzureStorageQueueMessagePublisher(
            new AzureStorageQueuePublisherOptions
            {
                PublisherName = "asq-pub-direct",
                ConnectionString = DummyStorageConnectionString,
                QueueName = "q-5",
            });
        services.AddAzureStorageQueueMessagePublisher(opt =>
        {
            opt.PublisherName = "asq-pub-action";
            opt.ConnectionString = DummyStorageConnectionString;
            opt.QueueName = "q-6";
        });
        services.AddMessagingAzureStorageQueue(config);

        using var provider = services.BuildServiceProvider();
        provider.GetServices<IMessageSource>().Should().HaveCount(3);
        provider.GetServices<IMessagePublisher>().Should().HaveCount(3);
    }
}
