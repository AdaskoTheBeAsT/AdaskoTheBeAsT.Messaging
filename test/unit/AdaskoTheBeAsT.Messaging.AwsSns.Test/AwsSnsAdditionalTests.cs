using System;
using System.Collections.Generic;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;
using AwesomeAssertions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Moq;
using Xunit;

namespace AdaskoTheBeAsT.Messaging.AwsSns.Test;

public sealed class AwsSnsAdditionalTests
{
    [Fact]
    public void OptionsDefaultsClientHelperAndConstructorValidationWork()
    {
        AwsSnsProvidersOptions.SectionName.Should().Be("Messaging:Aws");
        var providerOptions = new AwsSnsProvidersOptions();
        providerOptions.SnsPublishers.Should().BeEmpty();

        var defaults = new AwsSnsPublisherOptions();
        defaults.PublisherName.Should().BeEmpty();
        defaults.TopicArn.Should().BeEmpty();

        using var client = AwsSnsClientHelper.CreateClient(
            "us-east-1",
            "http://localhost:4566",
            "ak",
            "sk");
        client.Config.ServiceURL.Should().Be("http://localhost:4566/");
        client.Config.AuthenticationRegion.Should().Be("us-east-1");

        AwsSnsClientHelper
            .IsTransientError(
                new AmazonSimpleNotificationServiceException("t")
                {
                    StatusCode = HttpStatusCode.TooManyRequests,
                })
            .Should()
            .BeTrue();
        AwsSnsClientHelper
            .IsTransientError(
                new AmazonSimpleNotificationServiceException("t")
                {
                    StatusCode = HttpStatusCode.BadRequest,
                })
            .Should()
            .BeFalse();

        var missingName = () => new AwsSnsMessagePublisher(
            new AwsSnsPublisherOptions
            {
                TopicArn = "arn:aws:sns:us-east-1:000:t",
            });
        missingName.Should().Throw<ArgumentException>();

        var missingTopic = () => new AwsSnsMessagePublisher(
            new AwsSnsPublisherOptions
            {
                PublisherName = "sns-1",
            });
        missingTopic.Should().Throw<ArgumentException>();

        using var owned = new AwsSnsMessagePublisher(
            new AwsSnsPublisherOptions
            {
                PublisherName = " sns-owned ",
                TopicArn = " arn:aws:sns:us-east-1:000:t ",
                MessageGroupId = " grp ",
                Region = "us-east-1",
                ServiceUrl = "http://localhost:4566",
                AccessKeyId = "ak",
                SecretAccessKey = "sk",
            });
        owned.PublisherName.Should().Be("sns-owned");
    }

    [Fact]
    public async Task PublisherHandlesStandardTopicDefaultGroupNonTransientErrorAndDisposalAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        PublishRequest? captured = null;

        var sns = new Mock<IAmazonSimpleNotificationService>(MockBehavior.Strict);
        sns.Setup(c => c.PublishAsync(It.IsAny<PublishRequest>(), ct))
            .Callback<PublishRequest, CancellationToken>((
                r,
                _) => captured = r)
            .ReturnsAsync(
                new PublishResponse
                {
                    MessageId = "id-1",
                });

        using var stdPublisher = new AwsSnsMessagePublisher(
            "sns-std",
            "arn:aws:sns:us-east-1:000:standard",
            sns.Object);
        await stdPublisher.PublishAsync(OutboundMessage.FromUtf8String("body"), ct);

        captured.Should().NotBeNull();
        captured.Subject.Should().BeNull();
        captured.MessageGroupId.Should().BeNull();
        captured.MessageDeduplicationId.Should().BeNull();

        using var groupPublisher = new AwsSnsMessagePublisher(
            "sns-grp",
            "arn:aws:sns:us-east-1:000:events.fifo",
            sns.Object,
            messageGroupId: "default-grp");
        await groupPublisher.PublishAsync(OutboundMessage.FromUtf8String("body2"), ct);
        captured.MessageGroupId.Should().Be("default-grp");
        captured.MessageDeduplicationId.Should().BeNull();

        sns.Setup(c => c.PublishAsync(It.IsAny<PublishRequest>(), ct))
            .ThrowsAsync(
                new AmazonSimpleNotificationServiceException("bad request")
                {
                    StatusCode = HttpStatusCode.BadRequest,
                });

        var permanentAct = async () => await stdPublisher.PublishAsync(OutboundMessage.FromUtf8String("body"), ct);
        await permanentAct.Should().ThrowAsync<AmazonSimpleNotificationServiceException>();

        Func<Task> disposedAct;
        using (var temp = new AwsSnsMessagePublisher("sns-disposed", "arn:aws:sns:us-east-1:000:t", sns.Object))
        {
            disposedAct = async () => await temp.PublishAsync(OutboundMessage.FromUtf8String("body"), ct);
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
                    ["Messaging:Aws:SnsPublishers:0:PublisherName"] = "sns-cfg",
                    ["Messaging:Aws:SnsPublishers:0:TopicArn"] = "arn:aws:sns:us-east-1:000:topic",
                    ["Messaging:Aws:SnsPublishers:0:Region"] = "us-east-1",
                    ["Messaging:Aws:SnsPublishers:0:ServiceUrl"] = "http://localhost:4566",
                    ["Messaging:Aws:SnsPublishers:0:AccessKeyId"] = "ak",
                    ["Messaging:Aws:SnsPublishers:0:SecretAccessKey"] = "sk",
                })
            .Build();

        var services = new ServiceCollection();
        services.AddAwsSnsMessagePublisher(
            new AwsSnsPublisherOptions
            {
                PublisherName = "sns-direct",
                TopicArn = "arn:aws:sns:us-east-1:000:t1",
                Region = "us-east-1",
                ServiceUrl = "http://localhost:4566",
                AccessKeyId = "ak",
                SecretAccessKey = "sk",
            });
        services.AddAwsSnsMessagePublisher(opt =>
        {
            opt.PublisherName = "sns-action";
            opt.TopicArn = "arn:aws:sns:us-east-1:000:t2";
            opt.Region = "us-east-1";
            opt.ServiceUrl = "http://localhost:4566";
            opt.AccessKeyId = "ak";
            opt.SecretAccessKey = "sk";
        });
        services.AddMessagingAwsSns(config);

        using var provider = services.BuildServiceProvider();
        var publishers = provider.GetServices<IMessagePublisher>();
        publishers.Should().HaveCount(3);
        publishers.Should().Contain(p => p.PublisherName == "sns-direct");
        publishers.Should().Contain(p => p.PublisherName == "sns-action");
        publishers.Should().Contain(p => p.PublisherName == "sns-cfg");
    }
}
