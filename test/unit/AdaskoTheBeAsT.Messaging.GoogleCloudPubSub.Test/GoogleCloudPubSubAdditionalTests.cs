using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using AwesomeAssertions;
using Google.Api.Gax.Grpc;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Grpc.Core;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Moq;
using Xunit;

namespace AdaskoTheBeAsT.Messaging.GoogleCloudPubSub.Test;

public sealed class GoogleCloudPubSubAdditionalTests
{
    [Fact]
    public void OptionsErrorHelperAndConstructorsValidateAndBuildEmulatorClients()
    {
        GoogleCloudPubSubProvidersOptions.SectionName.Should().Be("Messaging:GoogleCloud");
        var providerOpts = new GoogleCloudPubSubProvidersOptions();
        providerOpts.PubSubSources.Should().BeEmpty();
        providerOpts.PubSubPublishers.Should().BeEmpty();

        var srcDefaults = new GoogleCloudPubSubSourceOptions();
        srcDefaults.SourceName.Should().Be("gcp-pubsub");
        srcDefaults.AckDeadlineSeconds.Should().Be(60);

        var pubDefaults = new GoogleCloudPubSubPublisherOptions();
        pubDefaults.PublisherName.Should().BeEmpty();

        GoogleCloudPubSubErrorHelper.IsTransientGrpcError(new RpcException(new Status(StatusCode.Unavailable, "u")))
            .Should()
            .BeTrue();
        GoogleCloudPubSubErrorHelper
            .IsTransientGrpcError(new RpcException(new Status(StatusCode.DeadlineExceeded, "d")))
            .Should()
            .BeTrue();
        GoogleCloudPubSubErrorHelper
            .IsTransientGrpcError(new RpcException(new Status(StatusCode.ResourceExhausted, "r")))
            .Should()
            .BeTrue();
        GoogleCloudPubSubErrorHelper.IsTransientGrpcError(new RpcException(new Status(StatusCode.Aborted, "a")))
            .Should()
            .BeTrue();
        GoogleCloudPubSubErrorHelper.IsTransientGrpcError(new RpcException(new Status(StatusCode.Internal, "i")))
            .Should()
            .BeTrue();
        GoogleCloudPubSubErrorHelper.IsTransientGrpcError(new RpcException(new Status(StatusCode.InvalidArgument, "x")))
            .Should()
            .BeFalse();

        var emulOnly = GoogleCloudPubSubClientHelper.ResolveClientSettings(endpoint: null, useEmulator: true);
        emulOnly.Endpoint.Should().BeNull();
        emulOnly.ChannelCredentials.Should().BeNull();
        emulOnly.EmulatorDetection.Should().Be(Google.Api.Gax.EmulatorDetection.EmulatorOnly);

        var prodEndpoint = GoogleCloudPubSubClientHelper.ResolveClientSettings(
            " custom.googleapis.com:443 ",
            useEmulator: false);
        prodEndpoint.Endpoint.Should().Be("custom.googleapis.com:443");
        prodEndpoint.ChannelCredentials.Should().BeNull();
        prodEndpoint.EmulatorDetection.Should().Be(Google.Api.Gax.EmulatorDetection.EmulatorOrProduction);

        // Publisher options validation
        var missingPubName = () => new GoogleCloudPubSubMessagePublisher(
            new GoogleCloudPubSubPublisherOptions
            {
                ProjectId = "p",
                TopicId = "t",
            });
        missingPubName.Should().Throw<ArgumentException>();

        var missingPubProj = () => new GoogleCloudPubSubMessagePublisher(
            new GoogleCloudPubSubPublisherOptions
            {
                PublisherName = "pub",
                TopicId = "t",
            });
        missingPubProj.Should().Throw<ArgumentException>();

        var missingPubTopic = () => new GoogleCloudPubSubMessagePublisher(
            new GoogleCloudPubSubPublisherOptions
            {
                PublisherName = "pub",
                ProjectId = "p",
            });
        missingPubTopic.Should().Throw<ArgumentException>();

        var emulatorPub = new GoogleCloudPubSubMessagePublisher(
            new GoogleCloudPubSubPublisherOptions
            {
                PublisherName = " gcp-emul-pub ",
                ProjectId = "proj-1",
                TopicId = "topic-1",
                Endpoint = "localhost:8085",
                UseEmulator = true,
                OrderingKey = "ord-default",
            });
        emulatorPub.PublisherName.Should().Be("gcp-emul-pub");

        // Source options validation
        var missingSrcName = () => new GoogleCloudPubSubMessageSource(
            new GoogleCloudPubSubSourceOptions
            {
                SourceName = " ",
                ProjectId = "p",
                SubscriptionId = "s",
            });
        missingSrcName.Should().Throw<ArgumentException>();

        var missingSrcProj = () => new GoogleCloudPubSubMessageSource(
            new GoogleCloudPubSubSourceOptions
            {
                SourceName = "src",
                SubscriptionId = "s",
            });
        missingSrcProj.Should().Throw<ArgumentException>();

        var missingSrcSub = () => new GoogleCloudPubSubMessageSource(
            new GoogleCloudPubSubSourceOptions
            {
                SourceName = "src",
                ProjectId = "p",
            });
        missingSrcSub.Should().Throw<ArgumentException>();

        var emulatorSrc = new GoogleCloudPubSubMessageSource(
            new GoogleCloudPubSubSourceOptions
            {
                SourceName = " gcp-emul-src ",
                ProjectId = "proj-1",
                SubscriptionId = "sub-1",
                DeadLetterTopicId = "dlq-1",
                DeadLetterTopicProjectId = "proj-dlq",
                Endpoint = "localhost:8085",
                UseEmulator = true,
                AckDeadlineSeconds = 40,
            });
        emulatorSrc.SourceName.Should().Be("gcp-emul-src");
    }

    [Fact]
    public async Task SourceAndPublisherCoverEdgeCasesDeadlineExceededCompleteAndTransientErrorsAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var subName = SubscriptionName.FromProjectSubscription("proj-1", "sub-1");
        var topicName = TopicName.FromProjectTopic("proj-1", "topic-1");

        var subscriber = new Mock<SubscriberServiceApiClient>(MockBehavior.Strict);
        var source = new GoogleCloudPubSubMessageSource("gcp-edge", subName, subscriber.Object, ackDeadlineSeconds: 30);

        // maxMessages <= 0 returns empty
        (await source.ReceiveAsync(0, TimeSpan.Zero, ct)).Should().BeEmpty();

        // Empty pull response returns empty
        subscriber
            .Setup(c => c.PullAsync(It.IsAny<PullRequest>(), It.IsAny<CallSettings>()))
            .ReturnsAsync(new PullResponse());
        (await source.ReceiveAsync(2, TimeSpan.Zero, ct)).Should().BeEmpty();

        // DeadlineExceeded without caller cancellation returns empty
        subscriber
            .Setup(c => c.PullAsync(It.IsAny<PullRequest>(), It.IsAny<CallSettings>()))
            .ThrowsAsync(new RpcException(new Status(StatusCode.DeadlineExceeded, "timeout")));
        (await source.ReceiveAsync(2, TimeSpan.FromMilliseconds(50), ct)).Should().BeEmpty();

        // Transient Unavailable throws TransientBrokerException
        subscriber
            .Setup(c => c.PullAsync(It.IsAny<PullRequest>(), It.IsAny<CallSettings>()))
            .ThrowsAsync(new RpcException(new Status(StatusCode.Unavailable, "down")));
        var pullTransient = async () => await source.ReceiveAsync(2, TimeSpan.FromSeconds(1), ct);
        await pullTransient.Should().ThrowAsync<TransientBrokerException>();

        // Valid message without DLQ exercises CompleteAsync, DeadLetterAsync fallback, and transient lease errors
        var received = new ReceivedMessage
        {
            AckId = "ack-2",
            DeliveryAttempt = 0,
            Message = new PubsubMessage
            {
                MessageId = "pm-2",
                Data = ByteString.CopyFromUtf8("hello"),
            },
        };
        subscriber
            .Setup(c => c.PullAsync(It.IsAny<PullRequest>(), It.IsAny<CallSettings>()))
            .ReturnsAsync(
                new PullResponse
                {
                    ReceivedMessages =
                    {
                        received,
                    },
                });
        subscriber
            .Setup(c => c.AcknowledgeAsync(subName, It.IsAny<IEnumerable<string>>(), ct))
            .Returns(Task.CompletedTask);
        subscriber
            .Setup(c => c.ModifyAckDeadlineAsync(subName, It.IsAny<IEnumerable<string>>(), 0, ct))
            .Returns(Task.CompletedTask);

        var leases = await source.ReceiveAsync(1, TimeSpan.FromSeconds(1), ct);
        leases.Should().ContainSingle();
        var lease = leases[0];
        lease.DeliveryCount.Should().Be(1);
        lease.RecommendedRenewInterval.Should().Be(TimeSpan.FromSeconds(15));
        await lease.CompleteAsync(ct);
        await lease.DeadLetterAsync("poison", cancellationToken: ct);

        var transientRpc = new RpcException(new Status(StatusCode.Unavailable, "down"));
        subscriber
            .Setup(c => c.ModifyAckDeadlineAsync(subName, It.IsAny<IEnumerable<string>>(), It.IsAny<int>(), ct))
            .ThrowsAsync(transientRpc);
        var renewTransient = async () => await lease.RenewLockAsync(ct);
        await renewTransient.Should().ThrowAsync<TransientBrokerException>();
        var abandonTransient = async () => await lease.AbandonAsync(cancellationToken: ct);
        await abandonTransient.Should().ThrowAsync<TransientBrokerException>();
        var dlqTransient = async () => await lease.DeadLetterAsync("reason", cancellationToken: ct);
        await dlqTransient.Should().ThrowAsync<TransientBrokerException>();

        subscriber
            .Setup(c => c.AcknowledgeAsync(subName, It.IsAny<IEnumerable<string>>(), ct))
            .ThrowsAsync(transientRpc);
        var completeTransient = async () => await lease.CompleteAsync(ct);
        await completeTransient.Should().ThrowAsync<TransientBrokerException>();

        await lease.DisposeAsync();

        // Publisher default ordering key + non-transient RpcException
        PubsubMessage? capturedPub = null;
        var pubClient = new Mock<PublisherServiceApiClient>(MockBehavior.Strict);
        pubClient
            .Setup(c => c.PublishAsync(topicName, It.IsAny<IEnumerable<PubsubMessage>>(), ct))
            .Callback<TopicName, IEnumerable<PubsubMessage>, CancellationToken>((
                _,
                msgs,
                _) =>
            {
                foreach (var m in msgs)
                {
                    capturedPub = m;
                }
            })
            .ReturnsAsync(
                new PublishResponse
                {
                    MessageIds =
                    {
                        "p-1",
                    },
                });

        var pub = new GoogleCloudPubSubMessagePublisher(
            "gcp-ord",
            topicName,
            pubClient.Object,
            orderingKey: "default-ord");
        await pub.PublishAsync(OutboundMessage.FromUtf8String("body", traceState: "ts=1"), ct);
        capturedPub!.OrderingKey.Should().Be("default-ord");
        capturedPub.Attributes[MessagingHeaderNames.TraceState].Should().Be("ts=1");

        pubClient
            .Setup(c => c.PublishAsync(topicName, It.IsAny<IEnumerable<PubsubMessage>>(), ct))
            .ThrowsAsync(new RpcException(new Status(StatusCode.PermissionDenied, "denied")));
        var permAct = async () => await pub.PublishAsync(OutboundMessage.FromUtf8String("body"), ct);
        await permAct.Should().ThrowAsync<RpcException>();
    }

    [Fact]
    public void ServiceCollectionExtensionsRegisterAllOverloads()
    {
        var config = new ConfigurationBuilder()
            .AddInMemoryCollection(
                new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase)
                {
                    ["Messaging:GoogleCloud:PubSubSources:0:SourceName"] = "gcp-src-cfg",
                    ["Messaging:GoogleCloud:PubSubSources:0:ProjectId"] = "proj-1",
                    ["Messaging:GoogleCloud:PubSubSources:0:SubscriptionId"] = "sub-1",
                    ["Messaging:GoogleCloud:PubSubSources:0:Endpoint"] = "localhost:8085",
                    ["Messaging:GoogleCloud:PubSubSources:0:UseEmulator"] = "true",
                    ["Messaging:GoogleCloud:PubSubPublishers:0:PublisherName"] = "gcp-pub-cfg",
                    ["Messaging:GoogleCloud:PubSubPublishers:0:ProjectId"] = "proj-1",
                    ["Messaging:GoogleCloud:PubSubPublishers:0:TopicId"] = "topic-1",
                    ["Messaging:GoogleCloud:PubSubPublishers:0:Endpoint"] = "localhost:8085",
                    ["Messaging:GoogleCloud:PubSubPublishers:0:UseEmulator"] = "true",
                })
            .Build();

        var services = new ServiceCollection();
        services.AddGoogleCloudPubSubMessageSource(
            new GoogleCloudPubSubSourceOptions
            {
                SourceName = "gcp-src-direct",
                ProjectId = "proj-1",
                SubscriptionId = "sub-2",
                Endpoint = "localhost:8085",
                UseEmulator = true,
            });
        services.AddGoogleCloudPubSubMessageSource(opt =>
        {
            opt.SourceName = "gcp-src-action";
            opt.ProjectId = "proj-1";
            opt.SubscriptionId = "sub-3";
            opt.Endpoint = "localhost:8085";
            opt.UseEmulator = true;
        });
        services.AddGoogleCloudPubSubMessagePublisher(
            new GoogleCloudPubSubPublisherOptions
            {
                PublisherName = "gcp-pub-direct",
                ProjectId = "proj-1",
                TopicId = "topic-2",
                Endpoint = "localhost:8085",
                UseEmulator = true,
            });
        services.AddGoogleCloudPubSubMessagePublisher(opt =>
        {
            opt.PublisherName = "gcp-pub-action";
            opt.ProjectId = "proj-1";
            opt.TopicId = "topic-3";
            opt.Endpoint = "localhost:8085";
            opt.UseEmulator = true;
        });
        services.AddMessagingGoogleCloudPubSub(config);

        using var provider = services.BuildServiceProvider();
        provider.GetServices<IMessageSource>().Should().HaveCount(3);
        provider.GetServices<IMessagePublisher>().Should().HaveCount(3);
    }
}
