using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Google.Api.Gax;
using Google.Api.Gax.Grpc;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Grpc.Core;

namespace AdaskoTheBeAsT.Messaging.GoogleCloudPubSub;

public sealed class GoogleCloudPubSubMessageSource : IMessageSource
{
    private readonly SubscriberServiceApiClient _subscriberClient;
    private readonly PublisherServiceApiClient? _deadLetterPublisher;
    private readonly SubscriptionName _subscriptionName;
    private readonly TopicName? _deadLetterTopicName;
    private readonly int _ackDeadlineSeconds;

    public GoogleCloudPubSubMessageSource(GoogleCloudPubSubSourceOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (string.IsNullOrWhiteSpace(options.SourceName))
        {
            throw new ArgumentException("GoogleCloudPubSubSourceOptions.SourceName is required.", nameof(options));
        }

        if (string.IsNullOrWhiteSpace(options.ProjectId))
        {
            throw new ArgumentException("GoogleCloudPubSubSourceOptions.ProjectId is required.", nameof(options));
        }

        if (string.IsNullOrWhiteSpace(options.SubscriptionId))
        {
            throw new ArgumentException(
                "GoogleCloudPubSubSourceOptions.SubscriptionId is required.",
                nameof(options));
        }

        SourceName = options.SourceName.Trim();
        _subscriptionName = SubscriptionName.FromProjectSubscription(
            options.ProjectId.Trim(),
            options.SubscriptionId.Trim());
        _ackDeadlineSeconds = Math.Clamp(options.AckDeadlineSeconds, 10, 600);
        _subscriberClient = CreateSubscriberClient(options.Endpoint, options.UseEmulator);

        if (!string.IsNullOrWhiteSpace(options.DeadLetterTopicId))
        {
            var dlqProject = string.IsNullOrWhiteSpace(options.DeadLetterTopicProjectId)
                ? options.ProjectId.Trim()
                : options.DeadLetterTopicProjectId.Trim();
            _deadLetterTopicName = TopicName.FromProjectTopic(dlqProject, options.DeadLetterTopicId.Trim());
            _deadLetterPublisher = GoogleCloudPubSubMessagePublisher.CreatePublisherClient(
                options.Endpoint,
                options.UseEmulator);
        }
    }

    public GoogleCloudPubSubMessageSource(
        string sourceName,
        SubscriptionName subscriptionName,
        SubscriberServiceApiClient subscriberClient,
        int ackDeadlineSeconds = 60,
        TopicName? deadLetterTopicName = null,
        PublisherServiceApiClient? deadLetterPublisher = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sourceName);
        ArgumentNullException.ThrowIfNull(subscriptionName);
        ArgumentNullException.ThrowIfNull(subscriberClient);

        SourceName = sourceName.Trim();
        _subscriptionName = subscriptionName;
        _subscriberClient = subscriberClient;
        _ackDeadlineSeconds = Math.Clamp(ackDeadlineSeconds, 10, 600);
        _deadLetterTopicName = deadLetterTopicName;
        _deadLetterPublisher = deadLetterPublisher;
    }

    public string SourceName { get; }

    public async Task<IReadOnlyList<IMessageLease>> ReceiveAsync(
        int maxMessages,
        TimeSpan maxWaitTime,
        CancellationToken cancellationToken = default)
    {
        if (maxMessages <= 0)
        {
            return [];
        }

        var timeout = maxWaitTime > TimeSpan.Zero ? maxWaitTime : TimeSpan.FromSeconds(1);
        var callSettings = CallSettings
            .FromExpiration(Expiration.FromTimeout(timeout))
            .WithCancellationToken(cancellationToken);

        try
        {
            var response = await _subscriberClient
                .PullAsync(
                    new PullRequest
                    {
                        SubscriptionAsSubscriptionName = _subscriptionName,
                        MaxMessages = Math.Clamp(maxMessages, 1, 100),
                    },
                    callSettings)
                .ConfigureAwait(false);

            if (response.ReceivedMessages.Count == 0)
            {
                return [];
            }

            var leases = new List<IMessageLease>(response.ReceivedMessages.Count);
            foreach (var received in response.ReceivedMessages)
            {
                leases.Add(CreateLease(received));
            }

            return leases;
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.DeadlineExceeded
                                      && !cancellationToken.IsCancellationRequested)
        {
            return [];
        }
        catch (RpcException ex) when (GoogleCloudPubSubErrorHelper.IsTransientGrpcError(ex))
        {
            throw new TransientBrokerException(
                SourceName,
                $"Google Cloud Pub/Sub transient error while pulling from '{_subscriptionName}': {ex.Message}",
                ex);
        }
    }

    internal static SubscriberServiceApiClient CreateSubscriberClient(
        string? endpoint,
        bool useEmulator)
    {
        var hasEndpoint = !string.IsNullOrWhiteSpace(endpoint);
        var builder = new SubscriberServiceApiClientBuilder();

        if (useEmulator && hasEndpoint)
        {
            builder.Endpoint = endpoint!.Trim();
            builder.ChannelCredentials = ChannelCredentials.Insecure;
            builder.EmulatorDetection = EmulatorDetection.None;
        }
        else
        {
            builder.EmulatorDetection = useEmulator
                ? EmulatorDetection.EmulatorOnly
                : EmulatorDetection.EmulatorOrProduction;
            if (hasEndpoint)
            {
                builder.Endpoint = endpoint!.Trim();
            }
        }

        return builder.Build();
    }

    private static string? GetHeaderValue(
        Dictionary<string, string> headers,
        string key) =>
        headers.TryGetValue(key, out var value) && !string.IsNullOrWhiteSpace(value)
            ? value.Trim()
            : null;

    private GoogleCloudPubSubMessageLease CreateLease(ReceivedMessage received)
    {
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (received.Message?.Attributes is not null)
        {
            foreach (var pair in received.Message.Attributes.Where(static kv =>
                         !string.IsNullOrWhiteSpace(kv.Key) && !string.IsNullOrWhiteSpace(kv.Value)))
            {
                headers[pair.Key] = pair.Value.Trim();
            }
        }

        var body = received.Message?.Data?.ToByteArray() ?? [];
        var messageId = GetHeaderValue(headers, MessagingHeaderNames.MessageId)
                        ?? (!string.IsNullOrWhiteSpace(received.Message?.MessageId)
                            ? received.Message.MessageId
                            : null);
        var correlationId = GetHeaderValue(headers, MessagingHeaderNames.CorrelationId);
        var subject = GetHeaderValue(headers, MessagingHeaderNames.Subject);
        var contentType = GetHeaderValue(headers, MessagingHeaderNames.ContentType);
        var partitionKey = !string.IsNullOrWhiteSpace(received.Message?.OrderingKey)
            ? received.Message.OrderingKey
            : null;
        var traceParent = GetHeaderValue(headers, MessagingHeaderNames.TraceParent);
        var traceState = GetHeaderValue(headers, MessagingHeaderNames.TraceState);
        var deliveryCount = received.DeliveryAttempt > 0 ? received.DeliveryAttempt : 1;

        return new GoogleCloudPubSubMessageLease(
            _subscriberClient,
            _deadLetterPublisher,
            _subscriptionName,
            _deadLetterTopicName,
            _ackDeadlineSeconds,
            SourceName,
            received,
            body,
            messageId,
            correlationId,
            subject,
            contentType,
            partitionKey,
            headers,
            deliveryCount,
            traceParent,
            traceState);
    }

#pragma warning disable S107 // Internal message lease captures broker envelope metadata and callbacks.
    private sealed class GoogleCloudPubSubMessageLease(
        SubscriberServiceApiClient subscriberClient,
        PublisherServiceApiClient? deadLetterPublisher,
        SubscriptionName subscriptionName,
        TopicName? deadLetterTopicName,
        int ackDeadlineSeconds,
        string sourceName,
        ReceivedMessage received,
        byte[] body,
        string? messageId,
        string? correlationId,
        string? subject,
        string? contentType,
        string? partitionKey,
        IReadOnlyDictionary<string, string> headers,
        int deliveryCount,
        string? traceParent,
        string? traceState)
        : IMessageLease
    {
        private readonly SubscriberServiceApiClient _subscriberClient = subscriberClient;
        private readonly PublisherServiceApiClient? _deadLetterPublisher = deadLetterPublisher;
        private readonly SubscriptionName _subscriptionName = subscriptionName;
        private readonly TopicName? _deadLetterTopicName = deadLetterTopicName;
        private readonly int _ackDeadlineSeconds = ackDeadlineSeconds;
        private readonly string _sourceName = sourceName;
        private readonly ReceivedMessage _received = received;
        private readonly byte[] _body = body;

        public string DeliveryId => _received.Message?.MessageId ?? _received.AckId ?? string.Empty;

        public int DeliveryCount { get; } = deliveryCount;

        public ReadOnlyMemory<byte> Body => _body;

        public string? MessageId { get; } = messageId;

        public string? CorrelationId { get; } = correlationId;

        public string? Subject { get; } = subject;

        public string? ContentType { get; } = contentType;

        public string? PartitionKey { get; } = partitionKey;

        public IReadOnlyDictionary<string, string> Headers { get; } = headers;

        public string? TraceParent { get; } = traceParent;

        public string? TraceState { get; } = traceState;

        public TimeSpan? RecommendedRenewInterval => TimeSpan.FromSeconds(Math.Max(5, _ackDeadlineSeconds / 2));

        public async Task RenewLockAsync(CancellationToken cancellationToken = default)
        {
            try
            {
                await _subscriberClient
                    .ModifyAckDeadlineAsync(
                        _subscriptionName,
                        [_received.AckId],
                        _ackDeadlineSeconds,
                        cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (RpcException ex) when (GoogleCloudPubSubErrorHelper.IsTransientGrpcError(ex))
            {
                throw new TransientBrokerException(
                    _sourceName,
                    $"Google Cloud Pub/Sub transient error while renewing ack deadline for '{DeliveryId}': {ex.Message}",
                    ex);
            }
        }

        public async Task CompleteAsync(CancellationToken cancellationToken = default)
        {
            try
            {
                await _subscriberClient
                    .AcknowledgeAsync(
                        _subscriptionName,
                        [_received.AckId],
                        cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (RpcException ex) when (GoogleCloudPubSubErrorHelper.IsTransientGrpcError(ex))
            {
                throw new TransientBrokerException(
                    _sourceName,
                    $"Google Cloud Pub/Sub transient error while acknowledging message '{DeliveryId}': {ex.Message}",
                    ex);
            }
        }

        public async Task AbandonAsync(
            TimeSpan? visibilityDelay = null,
            string? reason = null,
            CancellationToken cancellationToken = default)
        {
            var delaySeconds = visibilityDelay is { } delay && delay > TimeSpan.Zero
                ? Math.Clamp((int)Math.Ceiling(delay.TotalSeconds), 0, 600)
                : 0;

            try
            {
                await _subscriberClient
                    .ModifyAckDeadlineAsync(
                        _subscriptionName,
                        [_received.AckId],
                        delaySeconds,
                        cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (RpcException ex) when (GoogleCloudPubSubErrorHelper.IsTransientGrpcError(ex))
            {
                throw new TransientBrokerException(
                    _sourceName,
                    $"Google Cloud Pub/Sub transient error while abandoning message '{DeliveryId}': {ex.Message}",
                    ex);
            }
        }

        public async Task DeadLetterAsync(
            string reason,
            string? description = null,
            CancellationToken cancellationToken = default)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(reason);

            try
            {
                if (_deadLetterPublisher is not null
                    && _deadLetterTopicName is not null)
                {
                    var dlqMessage = new PubsubMessage
                    {
                        Data = _received.Message?.Data ?? ByteString.Empty,
                    };
                    if (_received.Message?.Attributes is not null)
                    {
                        foreach (var pair in _received.Message.Attributes)
                        {
                            dlqMessage.Attributes[pair.Key] = pair.Value;
                        }
                    }

                    dlqMessage.Attributes[MessagingHeaderNames.DeadLetterReason] = reason;
                    if (!string.IsNullOrWhiteSpace(description))
                    {
                        dlqMessage.Attributes[MessagingHeaderNames.DeadLetterDescription] = description;
                    }

                    await _deadLetterPublisher
                        .PublishAsync(_deadLetterTopicName, [dlqMessage], cancellationToken)
                        .ConfigureAwait(false);
                    await _subscriberClient
                        .AcknowledgeAsync(_subscriptionName, [_received.AckId], cancellationToken)
                        .ConfigureAwait(false);
                    return;
                }

                await _subscriberClient
                    .ModifyAckDeadlineAsync(_subscriptionName, [_received.AckId], 0, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (RpcException ex) when (GoogleCloudPubSubErrorHelper.IsTransientGrpcError(ex))
            {
                throw new TransientBrokerException(
                    _sourceName,
                    $"Google Cloud Pub/Sub transient error while dead-lettering message '{DeliveryId}': {ex.Message}",
                    ex);
            }
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
#pragma warning restore S107
}
