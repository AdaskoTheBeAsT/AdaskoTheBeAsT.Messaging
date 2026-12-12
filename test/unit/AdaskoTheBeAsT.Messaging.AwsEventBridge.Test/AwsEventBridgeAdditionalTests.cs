using System;
using System.Collections.Generic;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Amazon.EventBridge;
using Amazon.EventBridge.Model;
using AwesomeAssertions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Moq;
using Xunit;

namespace AdaskoTheBeAsT.Messaging.AwsEventBridge.Test;

public sealed class AwsEventBridgeAdditionalTests
{
    [Fact]
    public void OptionsDefaultsClientHelperAndConstructorValidationWork()
    {
        AwsEventBridgeProvidersOptions.SectionName.Should().Be("Messaging:Aws");
        var providerOptions = new AwsEventBridgeProvidersOptions();
        providerOptions.EventBridgePublishers.Should().BeEmpty();

        var defaults = new AwsEventBridgePublisherOptions();
        defaults.PublisherName.Should().BeEmpty();
        defaults.EventBusName.Should().Be("default");
        defaults.Source.Should().Be("adaskothebeast.messaging");
        defaults.DetailType.Should().Be("Message");

        using var explicitClient = AwsEventBridgeClientHelper.CreateClient(
            "us-east-1",
            "http://localhost:4566",
            "test-key",
            "test-secret");
        explicitClient.Config.ServiceURL.Should().Be("http://localhost:4566/");
        explicitClient.Config.AuthenticationRegion.Should().Be("us-east-1");

        AwsEventBridgeClientHelper
            .IsTransientError(
                new AmazonEventBridgeException("t")
                {
                    StatusCode = HttpStatusCode.RequestTimeout,
                })
            .Should()
            .BeTrue();
        AwsEventBridgeClientHelper
            .IsTransientError(
                new AmazonEventBridgeException("t")
                {
                    StatusCode = HttpStatusCode.TooManyRequests,
                })
            .Should()
            .BeTrue();
        AwsEventBridgeClientHelper
            .IsTransientError(
                new AmazonEventBridgeException("t")
                {
                    StatusCode = HttpStatusCode.BadRequest,
                })
            .Should()
            .BeFalse();

        var missingName = () => new AwsEventBridgeMessagePublisher(new AwsEventBridgePublisherOptions());
        missingName.Should().Throw<ArgumentException>();

        using var ownedPublisher = new AwsEventBridgeMessagePublisher(
            new AwsEventBridgePublisherOptions
            {
                PublisherName = " eb-owned ",
                EventBusName = " ",
                Source = " ",
                DetailType = " ",
                Region = "eu-west-1",
                ServiceUrl = "http://localhost:4566",
                AccessKeyId = "ak",
                SecretAccessKey = "sk",
            });
        ownedPublisher.PublisherName.Should().Be("eb-owned");
    }

    [Fact]
    public async Task PublisherHandlesEmptyDetailDefaultsNonTransientErrorsAndDisposalAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        PutEventsRequest? captured = null;

        var eb = new Mock<IAmazonEventBridge>(MockBehavior.Strict);
        eb.Setup(c => c.PutEventsAsync(It.IsAny<PutEventsRequest>(), ct))
            .Callback<PutEventsRequest, CancellationToken>((
                r,
                _) => captured = r)
            .ReturnsAsync(
                new PutEventsResponse
                {
                    FailedEntryCount = 0,
                    Entries = [],
                });

        using var publisher = new AwsEventBridgeMessagePublisher(
            "eb-1",
            "bus-1",
            eb.Object,
            source: " ",
            detailType: " ");

        var blankMsg = OutboundMessage.FromUtf8String("   ");
        await publisher.PublishAsync(blankMsg, ct);

        captured.Should().NotBeNull();
        captured.Entries[0].Detail.Should().Be("{}");
        captured.Entries[0].Source.Should().Be("adaskothebeast.messaging");
        captured.Entries[0].DetailType.Should().Be("Message");
        captured.Entries[0].TraceHeader.Should().BeNull();

        eb.Setup(c => c.PutEventsAsync(It.IsAny<PutEventsRequest>(), ct))
            .ReturnsAsync(
                new PutEventsResponse
                {
                    FailedEntryCount = 1,
                    Entries = [],
                });

        var unknownFailedAct = async () => await publisher.PublishAsync(blankMsg, ct);
        await unknownFailedAct.Should().ThrowAsync<TransientBrokerException>().WithMessage("*unknown error*");

        eb.Setup(c => c.PutEventsAsync(It.IsAny<PutEventsRequest>(), ct))
            .ThrowsAsync(
                new AmazonEventBridgeException("bad request")
                {
                    StatusCode = HttpStatusCode.BadRequest,
                });

        var permanentAct = async () => await publisher.PublishAsync(blankMsg, ct);
        await permanentAct.Should().ThrowAsync<AmazonEventBridgeException>();

        Func<Task> disposedAct;
        using (var temp = new AwsEventBridgeMessagePublisher("eb-disposed", "bus-1", eb.Object))
        {
            disposedAct = async () => await temp.PublishAsync(blankMsg, ct);
        }

        await disposedAct.Should().ThrowAsync<ObjectDisposedException>();
    }

    [Fact]
    public void ServiceCollectionExtensionsRegisterPublishersFromOptionsActionAndConfiguration()
    {
        var config = new ConfigurationBuilder()
            .AddInMemoryCollection(
                new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase)
                {
                    ["Messaging:Aws:EventBridgePublishers:0:PublisherName"] = "eb-cfg",
                    ["Messaging:Aws:EventBridgePublishers:0:EventBusName"] = "orders",
                    ["Messaging:Aws:EventBridgePublishers:0:Region"] = "us-east-1",
                    ["Messaging:Aws:EventBridgePublishers:0:ServiceUrl"] = "http://localhost:4566",
                    ["Messaging:Aws:EventBridgePublishers:0:AccessKeyId"] = "ak",
                    ["Messaging:Aws:EventBridgePublishers:0:SecretAccessKey"] = "sk",
                })
            .Build();

        var services = new ServiceCollection();
        services.AddAwsEventBridgeMessagePublisher(
            new AwsEventBridgePublisherOptions
            {
                PublisherName = "eb-direct",
                Region = "us-east-1",
                ServiceUrl = "http://localhost:4566",
                AccessKeyId = "ak",
                SecretAccessKey = "sk",
            });
        services.AddAwsEventBridgeMessagePublisher(opt =>
        {
            opt.PublisherName = "eb-action";
            opt.Region = "us-east-1";
            opt.ServiceUrl = "http://localhost:4566";
            opt.AccessKeyId = "ak";
            opt.SecretAccessKey = "sk";
        });
        services.AddMessagingAwsEventBridge(config);

        using var provider = services.BuildServiceProvider();
        var publishers = provider.GetServices<IMessagePublisher>();
        publishers.Should().HaveCount(3);
        publishers.Should().Contain(p => p.PublisherName == "eb-direct");
        publishers.Should().Contain(p => p.PublisherName == "eb-action");
        publishers.Should().Contain(p => p.PublisherName == "eb-cfg");
    }
}
