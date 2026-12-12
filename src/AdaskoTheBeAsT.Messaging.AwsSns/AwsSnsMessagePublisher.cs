using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;

namespace AdaskoTheBeAsT.Messaging.AwsSns;

public sealed class AwsSnsMessagePublisher
    : IMessagePublisher,
        IDisposable
{
    private readonly AmazonSimpleNotificationServiceClient? _ownedClient;
    private readonly IAmazonSimpleNotificationService _snsClient;
    private readonly string _topicArn;
    private readonly string? _messageGroupId;
    private readonly bool _isFifoTopic;
    private int _disposed;

    public AwsSnsMessagePublisher(AwsSnsPublisherOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (string.IsNullOrWhiteSpace(options.PublisherName))
        {
            throw new ArgumentException("AwsSnsPublisherOptions.PublisherName is required.", nameof(options));
        }

        if (string.IsNullOrWhiteSpace(options.TopicArn))
        {
            throw new ArgumentException("AwsSnsPublisherOptions.TopicArn is required.", nameof(options));
        }

        PublisherName = options.PublisherName.Trim();
        _topicArn = options.TopicArn.Trim();
        _messageGroupId = string.IsNullOrWhiteSpace(options.MessageGroupId) ? null : options.MessageGroupId.Trim();
        _isFifoTopic = _topicArn.EndsWith(".fifo", StringComparison.OrdinalIgnoreCase);
        _ownedClient = AwsSnsClientHelper.CreateClient(
            options.Region,
            options.ServiceUrl,
            options.AccessKeyId,
            options.SecretAccessKey);
        _snsClient = _ownedClient;
    }

    public AwsSnsMessagePublisher(
        string publisherName,
        string topicArn,
        IAmazonSimpleNotificationService snsClient,
        string? messageGroupId = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(publisherName);
        ArgumentException.ThrowIfNullOrWhiteSpace(topicArn);
        ArgumentNullException.ThrowIfNull(snsClient);

        PublisherName = publisherName.Trim();
        _topicArn = topicArn.Trim();
        _snsClient = snsClient;
        _messageGroupId = string.IsNullOrWhiteSpace(messageGroupId) ? null : messageGroupId.Trim();
        _isFifoTopic = _topicArn.EndsWith(".fifo", StringComparison.OrdinalIgnoreCase);
    }

    public string PublisherName { get; }

    public async Task PublishAsync(
        OutboundMessage message,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(message);

        var attributes = BuildAttributes(message);
        var request = new PublishRequest
        {
            TopicArn = _topicArn,
            Message = message.GetBodyAsUtf8String(),
            MessageAttributes = attributes,
        };

        if (!string.IsNullOrWhiteSpace(message.Subject))
        {
            request.Subject = message.Subject.Trim();
        }

        var groupId = !string.IsNullOrWhiteSpace(message.PartitionKey)
            ? message.PartitionKey.Trim()
            : _messageGroupId;
        if ((_isFifoTopic || !string.IsNullOrWhiteSpace(_messageGroupId))
            && !string.IsNullOrWhiteSpace(groupId))
        {
            request.MessageGroupId = groupId;
            if (!string.IsNullOrWhiteSpace(message.MessageId))
            {
                request.MessageDeduplicationId = message.MessageId.Trim();
            }
        }

        try
        {
            await _snsClient.PublishAsync(request, cancellationToken).ConfigureAwait(false);
        }
        catch (AmazonSimpleNotificationServiceException ex) when (AwsSnsClientHelper.IsTransientError(ex))
        {
            throw new TransientBrokerException(
                PublisherName,
                $"Amazon SNS transient error while publishing message '{message.MessageId ?? "(none)"}': {ex.Message}",
                ex);
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _ownedClient?.Dispose();
        }
    }

    private static Dictionary<string, MessageAttributeValue> BuildAttributes(OutboundMessage message)
    {
        var attributes = new Dictionary<string, MessageAttributeValue>(StringComparer.Ordinal);

        if (message.Headers is not null)
        {
            foreach (var pair in message.Headers.Where(static kv =>
                         !string.IsNullOrWhiteSpace(kv.Key) && !string.IsNullOrEmpty(kv.Value)))
            {
                attributes[pair.Key.Trim()] = CreateStringAttribute(pair.Value);
            }
        }

        if (!string.IsNullOrWhiteSpace(message.MessageId))
        {
            attributes[MessagingHeaderNames.MessageId] = CreateStringAttribute(message.MessageId.Trim());
        }

        if (!string.IsNullOrWhiteSpace(message.CorrelationId))
        {
            attributes[MessagingHeaderNames.CorrelationId] = CreateStringAttribute(message.CorrelationId.Trim());
        }

        if (!string.IsNullOrWhiteSpace(message.ContentType))
        {
            attributes[MessagingHeaderNames.ContentType] = CreateStringAttribute(message.ContentType.Trim());
        }

        if (!string.IsNullOrWhiteSpace(message.TraceParent))
        {
            attributes[MessagingHeaderNames.TraceParent] = CreateStringAttribute(message.TraceParent.Trim());
        }

        if (!string.IsNullOrWhiteSpace(message.TraceState))
        {
            attributes[MessagingHeaderNames.TraceState] = CreateStringAttribute(message.TraceState.Trim());
        }

        return attributes;
    }

    private static MessageAttributeValue CreateStringAttribute(string value) =>
        new()
        {
            DataType = "String",
            StringValue = value,
        };
}
