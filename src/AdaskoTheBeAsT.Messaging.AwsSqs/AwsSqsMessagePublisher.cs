using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Amazon.SQS;
using Amazon.SQS.Model;

namespace AdaskoTheBeAsT.Messaging.AwsSqs;

public sealed class AwsSqsMessagePublisher
    : IMessagePublisher,
        IDisposable
{
    private readonly AmazonSQSClient? _ownedClient;
    private readonly IAmazonSQS _sqsClient;
    private readonly string _queueUrl;
    private readonly string? _messageGroupId;
    private readonly bool _isFifoQueue;
    private int _disposed;

    public AwsSqsMessagePublisher(AwsSqsPublisherOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (string.IsNullOrWhiteSpace(options.PublisherName))
        {
            throw new ArgumentException("AwsSqsPublisherOptions.PublisherName is required.", nameof(options));
        }

        if (string.IsNullOrWhiteSpace(options.QueueUrl))
        {
            throw new ArgumentException("AwsSqsPublisherOptions.QueueUrl is required.", nameof(options));
        }

        PublisherName = options.PublisherName.Trim();
        _queueUrl = options.QueueUrl.Trim();
        _messageGroupId = string.IsNullOrWhiteSpace(options.MessageGroupId) ? null : options.MessageGroupId.Trim();
        _isFifoQueue = _queueUrl.EndsWith(".fifo", StringComparison.OrdinalIgnoreCase);
        _ownedClient = AwsSqsClientHelper.CreateClient(
            options.Region,
            options.ServiceUrl,
            options.AccessKeyId,
            options.SecretAccessKey);
        _sqsClient = _ownedClient;
    }

    public AwsSqsMessagePublisher(
        string publisherName,
        string queueUrl,
        IAmazonSQS sqsClient,
        string? messageGroupId = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(publisherName);
        ArgumentException.ThrowIfNullOrWhiteSpace(queueUrl);
        ArgumentNullException.ThrowIfNull(sqsClient);

        PublisherName = publisherName.Trim();
        _queueUrl = queueUrl.Trim();
        _sqsClient = sqsClient;
        _messageGroupId = string.IsNullOrWhiteSpace(messageGroupId) ? null : messageGroupId.Trim();
        _isFifoQueue = _queueUrl.EndsWith(".fifo", StringComparison.OrdinalIgnoreCase);
    }

    public string PublisherName { get; }

    public async Task PublishAsync(
        OutboundMessage message,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(message);

        var attributes = BuildAttributes(message);
        var request = new SendMessageRequest
        {
            QueueUrl = _queueUrl,
            MessageBody = message.GetBodyAsUtf8String(),
            MessageAttributes = attributes,
        };

        var groupId = !string.IsNullOrWhiteSpace(message.PartitionKey)
            ? message.PartitionKey.Trim()
            : _messageGroupId;
        if ((_isFifoQueue || !string.IsNullOrWhiteSpace(_messageGroupId))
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
            await _sqsClient.SendMessageAsync(request, cancellationToken).ConfigureAwait(false);
        }
        catch (AmazonSQSException ex) when (AwsSqsClientHelper.IsTransientError(ex))
        {
            throw new TransientBrokerException(
                PublisherName,
                $"Amazon SQS transient error while publishing message '{message.MessageId ?? "(none)"}': {ex.Message}",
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

        if (!string.IsNullOrWhiteSpace(message.Subject))
        {
            attributes[MessagingHeaderNames.Subject] = CreateStringAttribute(message.Subject.Trim());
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
