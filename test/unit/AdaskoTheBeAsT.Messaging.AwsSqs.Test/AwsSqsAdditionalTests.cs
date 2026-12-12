using System;
using System.Collections.Generic;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Amazon.SQS;
using Amazon.SQS.Model;
using AwesomeAssertions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Moq;
using Xunit;

namespace AdaskoTheBeAsT.Messaging.AwsSqs.Test;

public sealed class AwsSqsAdditionalTests
{
    [Fact]
    public void OptionsDefaultsClientHelperAndConstructorsValidateAndDispose()
    {
        AwsSqsProvidersOptions.SectionName.Should().Be("Messaging:Aws");
        var providerOpts = new AwsSqsProvidersOptions();
        providerOpts.SqsSources.Should().BeEmpty();
        providerOpts.SqsPublishers.Should().BeEmpty();

        var srcDefaults = new AwsSqsSourceOptions();
        srcDefaults.SourceName.Should().Be("aws-sqs");
        srcDefaults.VisibilityTimeoutSeconds.Should().Be(60);

        var pubDefaults = new AwsSqsPublisherOptions();
        pubDefaults.PublisherName.Should().BeEmpty();
        pubDefaults.QueueUrl.Should().BeEmpty();

        using var client = AwsSqsClientHelper.CreateClient("us-east-1", "http://localhost:4566", "ak", "sk");
        client.Config.ServiceURL.Should().Be("http://localhost:4566/");

        AwsSqsClientHelper
            .IsTransientError(
                new AmazonSQSException("t")
                {
                    StatusCode = HttpStatusCode.RequestTimeout,
                })
            .Should()
            .BeTrue();
        AwsSqsClientHelper
            .IsTransientError(
                new AmazonSQSException("t")
                {
                    StatusCode = HttpStatusCode.BadRequest,
                })
            .Should()
            .BeFalse();

        var missingSrcName = () => new AwsSqsMessageSource(
            new AwsSqsSourceOptions
            {
                SourceName = " ",
                QueueUrl = "http://localhost:4566/000/q",
            });
        missingSrcName.Should().Throw<ArgumentException>();

        var missingSrcQueue = () => new AwsSqsMessageSource(
            new AwsSqsSourceOptions
            {
                SourceName = "sqs",
            });
        missingSrcQueue.Should().Throw<ArgumentException>();

        var missingPubName = () => new AwsSqsMessagePublisher(
            new AwsSqsPublisherOptions
            {
                QueueUrl = "http://localhost:4566/000/q",
            });
        missingPubName.Should().Throw<ArgumentException>();

        var missingPubQueue = () => new AwsSqsMessagePublisher(
            new AwsSqsPublisherOptions
            {
                PublisherName = "sqs-pub",
            });
        missingPubQueue.Should().Throw<ArgumentException>();

        using var ownedSource = new AwsSqsMessageSource(
            new AwsSqsSourceOptions
            {
                SourceName = " sqs-in ",
                QueueUrl = " http://localhost:4566/000/q ",
                DeadLetterQueueUrl = " http://localhost:4566/000/dlq ",
                Region = "us-east-1",
                ServiceUrl = "http://localhost:4566",
                AccessKeyId = "ak",
                SecretAccessKey = "sk",
                VisibilityTimeoutSeconds = 30,
                UnwrapSnsEnvelope = true,
            });
        ownedSource.SourceName.Should().Be("sqs-in");

        using var ownedPub = new AwsSqsMessagePublisher(
            new AwsSqsPublisherOptions
            {
                PublisherName = " sqs-out ",
                QueueUrl = " http://localhost:4566/000/q.fifo ",
                MessageGroupId = " grp ",
                Region = "us-east-1",
                ServiceUrl = "http://localhost:4566",
                AccessKeyId = "ak",
                SecretAccessKey = "sk",
            });
        ownedPub.PublisherName.Should().Be("sqs-out");
    }

    [Fact]
    public async Task SourceCoversEdgeCasesCompleteWithoutDlqAndTransientErrorsAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        const string queueUrl = "http://localhost:4566/000/q";

        var sqs = new Mock<IAmazonSQS>(MockBehavior.Strict);
        using var source = new AwsSqsMessageSource(
            "sqs-edge",
            queueUrl,
            sqs.Object,
            visibilityTimeoutSeconds: 40,
            unwrapSnsEnvelope: true);

        // maxMessages <= 0 returns empty without calling SQS
        (await source.ReceiveAsync(0, TimeSpan.Zero, ct)).Should().BeEmpty();

        // Empty response returns empty
        sqs.Setup(c => c.ReceiveMessageAsync(It.Is<ReceiveMessageRequest>(r => r.WaitTimeSeconds == 0), ct))
            .ReturnsAsync(
                new ReceiveMessageResponse
                {
                    Messages = [],
                });
        (await source.ReceiveAsync(2, TimeSpan.Zero, ct)).Should().BeEmpty();

        // Multiple malformed/non-SNS payloads + MessageAttributes + Complete + DeadLetter without DLQ
        sqs.Setup(c => c.ReceiveMessageAsync(It.Is<ReceiveMessageRequest>(r => r.WaitTimeSeconds == 1), ct))
            .ReturnsAsync(
                new ReceiveMessageResponse
                {
                    Messages =
                    [
                        new Message
                        {
                            MessageId = "m-plain",
                            ReceiptHandle = "rh-plain",
                            Body = "plain-text",
                            MessageAttributes = new Dictionary<string, MessageAttributeValue>(StringComparer.Ordinal)
                            {
                                ["x-custom"] = new()
                                {
                                    DataType = "String",
                                    StringValue = " val ",
                                },
                                [MessagingHeaderNames.TraceState] = new()
                                {
                                    DataType = "String",
                                    StringValue = "k=v",
                                },
                            },
                        },
                        new Message
                        {
                            MessageId = "m-badjson",
                            ReceiptHandle = "rh-badjson",
                            Body = "{not-json",
                        },
                        new Message
                        {
                            MessageId = "m-notnotif",
                            ReceiptHandle = "rh-notnotif",
                            Body = """{"Type":"Other","TopicArn":"arn","Message":"x"}""",
                        },
                        new Message
                        {
                            MessageId = "m-notopic",
                            ReceiptHandle = "rh-notopic",
                            Body = """{"Type":"Notification","Message":"x"}""",
                        },
                        new Message
                        {
                            MessageId = "m-nomsg",
                            ReceiptHandle = "rh-nomsg",
                            Body = """{"Type":"Notification","TopicArn":"arn:aws:sns:us-east-1:000:t"}""",
                        },
                    ],
                });

        sqs.Setup(c => c.DeleteMessageAsync(
                It.Is<DeleteMessageRequest>(r => r.ReceiptHandle == "rh-plain"),
                ct))
            .ReturnsAsync(new DeleteMessageResponse());
        sqs.Setup(c => c.ChangeMessageVisibilityAsync(
                It.Is<ChangeMessageVisibilityRequest>(r => r.ReceiptHandle == "rh-badjson" && r.VisibilityTimeout == 0),
                ct))
            .ReturnsAsync(new ChangeMessageVisibilityResponse());

        var leases = await source.ReceiveAsync(5, TimeSpan.FromMilliseconds(500), ct);
        leases.Should().HaveCount(5);

        leases[0].RecommendedRenewInterval.Should().Be(TimeSpan.FromSeconds(20));
        leases[0].Headers["x-custom"].Should().Be("val");
        leases[0].TraceState.Should().Be("k=v");
        leases[0].DeliveryCount.Should().Be(1);
        await leases[0].CompleteAsync(ct);
        await leases[0].DisposeAsync();

        // DeadLetter without DLQ resets visibility to 0
        await leases[1].DeadLetterAsync("poison", cancellationToken: ct);

        // Transient errors on receive, renew, complete, abandon, dead-letter
        var transientEx = new AmazonSQSException("throttled")
        {
            StatusCode = HttpStatusCode.TooManyRequests,
        };
        sqs.Setup(c => c.ReceiveMessageAsync(It.IsAny<ReceiveMessageRequest>(), ct)).ThrowsAsync(transientEx);
        var receiveTransient = async () => await source.ReceiveAsync(1, TimeSpan.FromSeconds(1), ct);
        await receiveTransient.Should().ThrowAsync<TransientBrokerException>();

        sqs.Setup(c => c.ChangeMessageVisibilityAsync(It.IsAny<ChangeMessageVisibilityRequest>(), ct))
            .ThrowsAsync(transientEx);
        var renewTransient = async () => await leases[2].RenewLockAsync(ct);
        await renewTransient.Should().ThrowAsync<TransientBrokerException>();
        var abandonTransient = async () => await leases[2].AbandonAsync(cancellationToken: ct);
        await abandonTransient.Should().ThrowAsync<TransientBrokerException>();
        var dlqTransient = async () => await leases[2].DeadLetterAsync("reason", cancellationToken: ct);
        await dlqTransient.Should().ThrowAsync<TransientBrokerException>();

        sqs.Setup(c => c.DeleteMessageAsync(It.IsAny<DeleteMessageRequest>(), ct)).ThrowsAsync(transientEx);
        var completeTransient = async () => await leases[2].CompleteAsync(ct);
        await completeTransient.Should().ThrowAsync<TransientBrokerException>();

        Func<Task> disposedAct;
        using (var temp = new AwsSqsMessageSource("sqs-disposed", queueUrl, sqs.Object))
        {
            disposedAct = async () => _ = await temp.ReceiveAsync(1, TimeSpan.FromSeconds(1), ct);
        }

        await disposedAct.Should().ThrowAsync<ObjectDisposedException>();
    }

    [Fact]
    public async Task PublisherHandlesDefaultGroupNonTransientErrorAndDisposalAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        SendMessageRequest? captured = null;
        var sqs = new Mock<IAmazonSQS>(MockBehavior.Strict);
        sqs.Setup(c => c.SendMessageAsync(It.IsAny<SendMessageRequest>(), ct))
            .Callback<SendMessageRequest, CancellationToken>((
                r,
                _) => captured = r)
            .ReturnsAsync(new SendMessageResponse());

        using var pub = new AwsSqsMessagePublisher(
            "sqs-grp",
            "http://localhost:4566/000/q.fifo",
            sqs.Object,
            messageGroupId: "default-grp");
        await pub.PublishAsync(OutboundMessage.FromUtf8String("body"), ct);
        captured!.MessageGroupId.Should().Be("default-grp");
        captured.MessageDeduplicationId.Should().BeNull();

        sqs.Setup(c => c.SendMessageAsync(It.IsAny<SendMessageRequest>(), ct))
            .ThrowsAsync(
                new AmazonSQSException("bad request")
                {
                    StatusCode = HttpStatusCode.BadRequest,
                });
        var permanentAct = async () => await pub.PublishAsync(OutboundMessage.FromUtf8String("body"), ct);
        await permanentAct.Should().ThrowAsync<AmazonSQSException>();

        Func<Task> disposedAct;
        using (var temp = new AwsSqsMessagePublisher("sqs-pub-disposed", "http://localhost:4566/000/q", sqs.Object))
        {
            disposedAct = async () => await temp.PublishAsync(OutboundMessage.FromUtf8String("body"), ct);
        }

        await disposedAct.Should().ThrowAsync<ObjectDisposedException>();
    }

    [Fact]
    public void ServiceCollectionExtensionsRegisterSourcesAndPublishersFromAllOverloads()
    {
        var config = new ConfigurationBuilder()
            .AddInMemoryCollection(
                new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase)
                {
                    ["Messaging:Aws:SqsSources:0:SourceName"] = "sqs-src-cfg",
                    ["Messaging:Aws:SqsSources:0:QueueUrl"] = "http://localhost:4566/000/q1",
                    ["Messaging:Aws:SqsSources:0:Region"] = "us-east-1",
                    ["Messaging:Aws:SqsSources:0:ServiceUrl"] = "http://localhost:4566",
                    ["Messaging:Aws:SqsSources:0:AccessKeyId"] = "ak",
                    ["Messaging:Aws:SqsSources:0:SecretAccessKey"] = "sk",
                    ["Messaging:Aws:SqsPublishers:0:PublisherName"] = "sqs-pub-cfg",
                    ["Messaging:Aws:SqsPublishers:0:QueueUrl"] = "http://localhost:4566/000/q2",
                    ["Messaging:Aws:SqsPublishers:0:Region"] = "us-east-1",
                    ["Messaging:Aws:SqsPublishers:0:ServiceUrl"] = "http://localhost:4566",
                    ["Messaging:Aws:SqsPublishers:0:AccessKeyId"] = "ak",
                    ["Messaging:Aws:SqsPublishers:0:SecretAccessKey"] = "sk",
                })
            .Build();

        var services = new ServiceCollection();
        services.AddAwsSqsMessageSource(
            new AwsSqsSourceOptions
            {
                SourceName = "sqs-src-direct",
                QueueUrl = "http://localhost:4566/000/q3",
                Region = "us-east-1",
                ServiceUrl = "http://localhost:4566",
                AccessKeyId = "ak",
                SecretAccessKey = "sk",
            });
        services.AddAwsSqsMessageSource(opt =>
        {
            opt.SourceName = "sqs-src-action";
            opt.QueueUrl = "http://localhost:4566/000/q4";
            opt.Region = "us-east-1";
            opt.ServiceUrl = "http://localhost:4566";
            opt.AccessKeyId = "ak";
            opt.SecretAccessKey = "sk";
        });
        services.AddAwsSqsMessagePublisher(
            new AwsSqsPublisherOptions
            {
                PublisherName = "sqs-pub-direct",
                QueueUrl = "http://localhost:4566/000/q5",
                Region = "us-east-1",
                ServiceUrl = "http://localhost:4566",
                AccessKeyId = "ak",
                SecretAccessKey = "sk",
            });
        services.AddAwsSqsMessagePublisher(opt =>
        {
            opt.PublisherName = "sqs-pub-action";
            opt.QueueUrl = "http://localhost:4566/000/q6";
            opt.Region = "us-east-1";
            opt.ServiceUrl = "http://localhost:4566";
            opt.AccessKeyId = "ak";
            opt.SecretAccessKey = "sk";
        });
        services.AddMessagingAwsSqs(config);

        using var provider = services.BuildServiceProvider();
        provider.GetServices<IMessageSource>().Should().HaveCount(3);
        provider.GetServices<IMessagePublisher>().Should().HaveCount(3);
    }
}
