using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using AdaskoTheBeAsT.Messaging.IntegrationTest.Shared;
using AwesomeAssertions;
using Google.Api.Gax;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Grpc.Core;
using Reqnroll;
using Testcontainers.PubSub;
using Xunit;

#pragma warning disable IDISP003, IDISP006, IDISP013 // Reqnroll scenario step class manages Testcontainers lifecycle in IAsyncDisposable.

namespace AdaskoTheBeAsT.Messaging.GoogleCloudPubSub.IntegrationTest.Steps;

[Binding]
[Scope(Feature = "GoogleCloudPubSubMessaging")]
public sealed class GoogleCloudPubSubMessagingSteps : IAsyncDisposable
{
    private const string ProjectId = "messaging-test-project";

    private PubSubContainer? _container;
    private string _endpoint = string.Empty;
    private SubscriberServiceApiClient? _subscriber;
    private SubscriptionName? _dlqSub;
    private SubscriptionName? _outboundSub;

    private ContainerTestGuard.IntegrationPayload? _receivedPayload;
    private string? _receivedTraceParent;
    private string? _dlqPayload;
    private ContainerTestGuard.IntegrationPayload? _outboundReceived;

    [Given(
        "a running Google Cloud PubSub emulator with inbound, outbound, and dead-letter topics seeded with valid and poison messages")]
    public async Task GivenRunningPubSubEmulatorAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        _container = new PubSubBuilder("gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators").Build();
        await _container.StartAsync(ct);

        _endpoint = _container.GetEmulatorEndpoint();
        var inboundTopic = TopicName.FromProjectTopic(ProjectId, "messaging-in");
        var inboundSub = SubscriptionName.FromProjectSubscription(ProjectId, "messaging-in-sub");
        var dlqTopic = TopicName.FromProjectTopic(ProjectId, "messaging-dlq");
        _dlqSub = SubscriptionName.FromProjectSubscription(ProjectId, "messaging-dlq-sub");
        var outboundTopic = TopicName.FromProjectTopic(ProjectId, "messaging-out");
        _outboundSub = SubscriptionName.FromProjectSubscription(ProjectId, "messaging-out-sub");

        var publisher = await new PublisherServiceApiClientBuilder
        {
            Endpoint = _endpoint,
            ChannelCredentials = ChannelCredentials.Insecure,
            EmulatorDetection = EmulatorDetection.None,
        }.BuildAsync(ct);

        _subscriber = await new SubscriberServiceApiClientBuilder
        {
            Endpoint = _endpoint,
            ChannelCredentials = ChannelCredentials.Insecure,
            EmulatorDetection = EmulatorDetection.None,
        }.BuildAsync(ct);

        await publisher.CreateTopicAsync(inboundTopic, ct);
        await publisher.CreateTopicAsync(dlqTopic, ct);
        await publisher.CreateTopicAsync(outboundTopic, ct);

        await _subscriber.CreateSubscriptionAsync(
            inboundSub,
            inboundTopic,
            pushConfig: null,
            ackDeadlineSeconds: 30,
            ct);
        await _subscriber.CreateSubscriptionAsync(_dlqSub, dlqTopic, pushConfig: null, ackDeadlineSeconds: 30, ct);
        await _subscriber.CreateSubscriptionAsync(
            _outboundSub,
            outboundTopic,
            pushConfig: null,
            ackDeadlineSeconds: 30,
            ct);

        var inbound = ContainerTestGuard.CreateOutboundMessage(
            new ContainerTestGuard.IntegrationPayload("gcp-1", "corr-gcp-1", "inbound", 1),
            traceParent: "00-gcp-trace-01");

        var validMessage = new PubsubMessage
        {
            Data = ByteString.CopyFromUtf8(inbound.GetBodyAsUtf8String()),
        };
        validMessage.Attributes[MessagingHeaderNames.TraceParent] = "00-gcp-trace-01";

        await publisher.PublishAsync(
            inboundTopic,
            [
                validMessage,
                new PubsubMessage
                {
                    Data = ByteString.CopyFromUtf8("not-json-gcp"),
                },
            ],
            ct);
    }

    [When(
        "I pull both PubSub messages, renew ack deadline and complete the valid message, dead-letter the poison message, and publish an outbound message")]
    public async Task WhenIExercisePubSubAsync()
    {
        var ct = TestContext.Current.CancellationToken;

        var source = new GoogleCloudPubSubMessageSource(
            new GoogleCloudPubSubSourceOptions
            {
                SourceName = "gcp-in",
                ProjectId = ProjectId,
                SubscriptionId = "messaging-in-sub",
                DeadLetterTopicId = "messaging-dlq",
                Endpoint = _endpoint,
                UseEmulator = true,
            });

        var leases = new List<IMessageLease>();
        var deadline = DateTimeOffset.UtcNow.AddSeconds(20);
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
        _receivedTraceParent = validLease.TraceParent;
        await validLease.RenewLockAsync(ct);
        await validLease.CompleteAsync(ct);

        poisonLease.Should().NotBeNull();
        await poisonLease.DeadLetterAsync("InvalidPayload", "Bad JSON", ct);

        var dlqPull = await _subscriber!.PullAsync(_dlqSub!, maxMessages: 1, ct);
        dlqPull.ReceivedMessages.Should().ContainSingle();
        _dlqPayload = dlqPull.ReceivedMessages[0].Message.Data.ToStringUtf8();

        var publisher = new GoogleCloudPubSubMessagePublisher(
            new GoogleCloudPubSubPublisherOptions
            {
                PublisherName = "gcp-out",
                ProjectId = ProjectId,
                TopicId = "messaging-out",
                Endpoint = _endpoint,
                UseEmulator = true,
            });

        var outbound = ContainerTestGuard.CreateOutboundMessage(
            new ContainerTestGuard.IntegrationPayload("gcp-1", "corr-gcp-1", "outbound", 2),
            subject: "pubsub.done",
            traceParent: "00-gcp-trace-01",
            traceState: "st=gcp");
        await publisher.PublishAsync(outbound, ct);

        var outPull = await _subscriber.PullAsync(_outboundSub!, maxMessages: 1, ct);
        outPull.ReceivedMessages.Should().ContainSingle();
        _outboundReceived = ContainerTestGuard.DeserializePayload(
            outPull.ReceivedMessages[0].Message.Data.ToStringUtf8());
    }

    [Then(
        "the valid PubSub message carries trace context and both outbound and DLQ subscriptions receive expected messages")]
    public void ThenPubSubResultsMatchExpectations()
    {
        _receivedPayload.Should().NotBeNull();
        _receivedPayload.Id.Should().Be("gcp-1");
        _receivedTraceParent.Should().Be("00-gcp-trace-01");
        _dlqPayload.Should().Be("not-json-gcp");

        _outboundReceived.Should().NotBeNull();
        _outboundReceived.Id.Should().Be("gcp-1");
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
