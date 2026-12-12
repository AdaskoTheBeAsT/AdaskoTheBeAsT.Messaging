using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Google.Api.Gax;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Grpc.Core;

namespace AdaskoTheBeAsT.Messaging.GoogleCloudPubSub;

public sealed class GoogleCloudPubSubMessagePublisher : IMessagePublisher
{
    private readonly PublisherServiceApiClient _publisherClient;
    private readonly TopicName _topicName;
    private readonly string? _orderingKey;

    public GoogleCloudPubSubMessagePublisher(GoogleCloudPubSubPublisherOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (string.IsNullOrWhiteSpace(options.PublisherName))
        {
            throw new ArgumentException(
                "GoogleCloudPubSubPublisherOptions.PublisherName is required.",
                nameof(options));
        }

        if (string.IsNullOrWhiteSpace(options.ProjectId))
        {
            throw new ArgumentException(
                "GoogleCloudPubSubPublisherOptions.ProjectId is required.",
                nameof(options));
        }

        if (string.IsNullOrWhiteSpace(options.TopicId))
        {
            throw new ArgumentException(
                "GoogleCloudPubSubPublisherOptions.TopicId is required.",
                nameof(options));
        }

        PublisherName = options.PublisherName.Trim();
        _topicName = TopicName.FromProjectTopic(options.ProjectId.Trim(), options.TopicId.Trim());
        _orderingKey = string.IsNullOrWhiteSpace(options.OrderingKey) ? null : options.OrderingKey.Trim();
        _publisherClient = CreatePublisherClient(options.Endpoint, options.UseEmulator);
    }

    public GoogleCloudPubSubMessagePublisher(
        string publisherName,
        TopicName topicName,
        PublisherServiceApiClient publisherClient,
        string? orderingKey = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(publisherName);
        ArgumentNullException.ThrowIfNull(topicName);
        ArgumentNullException.ThrowIfNull(publisherClient);

        PublisherName = publisherName.Trim();
        _topicName = topicName;
        _publisherClient = publisherClient;
        _orderingKey = string.IsNullOrWhiteSpace(orderingKey) ? null : orderingKey.Trim();
    }

    public string PublisherName { get; }

    public async Task PublishAsync(
        OutboundMessage message,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);

        var pubsubMessage = BuildPubsubMessage(message, _orderingKey);

        try
        {
            await _publisherClient
                .PublishAsync(_topicName, [pubsubMessage], cancellationToken)
                .ConfigureAwait(false);
        }
        catch (RpcException ex) when (GoogleCloudPubSubErrorHelper.IsTransientGrpcError(ex))
        {
            throw new TransientBrokerException(
                PublisherName,
                $"Google Cloud Pub/Sub transient error while publishing message '{message.MessageId ?? "(none)"}': {ex.Message}",
                ex);
        }
    }

    internal static PublisherServiceApiClient CreatePublisherClient(
        string? endpoint,
        bool useEmulator)
    {
        var hasEndpoint = !string.IsNullOrWhiteSpace(endpoint);
        var builder = new PublisherServiceApiClientBuilder();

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

    private static PubsubMessage BuildPubsubMessage(
        OutboundMessage message,
        string? defaultOrderingKey)
    {
        var pubsubMessage = new PubsubMessage
        {
            Data = ByteString.CopyFrom(message.Body.Span),
        };

        var orderingKey = !string.IsNullOrWhiteSpace(message.PartitionKey)
            ? message.PartitionKey.Trim()
            : defaultOrderingKey;
        if (!string.IsNullOrWhiteSpace(orderingKey))
        {
            pubsubMessage.OrderingKey = orderingKey;
        }

        if (message.Headers is not null)
        {
            foreach (var pair in message.Headers.Where(static kv =>
                         !string.IsNullOrWhiteSpace(kv.Key) && kv.Value is not null))
            {
                pubsubMessage.Attributes[pair.Key.Trim()] = pair.Value;
            }
        }

        AddIfPresent(pubsubMessage, MessagingHeaderNames.MessageId, message.MessageId);
        AddIfPresent(pubsubMessage, MessagingHeaderNames.CorrelationId, message.CorrelationId);
        AddIfPresent(pubsubMessage, MessagingHeaderNames.Subject, message.Subject);
        AddIfPresent(pubsubMessage, MessagingHeaderNames.ContentType, message.ContentType);
        AddIfPresent(pubsubMessage, MessagingHeaderNames.TraceParent, message.TraceParent);
        AddIfPresent(pubsubMessage, MessagingHeaderNames.TraceState, message.TraceState);
        return pubsubMessage;
    }

    private static void AddIfPresent(
        PubsubMessage pubsubMessage,
        string key,
        string? value)
    {
        if (!string.IsNullOrWhiteSpace(value))
        {
            pubsubMessage.Attributes[key] = value.Trim();
        }
    }
}
