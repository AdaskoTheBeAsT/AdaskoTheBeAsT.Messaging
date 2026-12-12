using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Amazon.SQS;
using Amazon.SQS.Model;

namespace AdaskoTheBeAsT.Messaging.AwsSqs;

public sealed class AwsSqsMessageSource
    : IMessageSource,
        IDisposable
{
    private static readonly List<string> SystemAttributeNames = ["ApproximateReceiveCount", "MessageGroupId"];
    private static readonly List<string> AllMessageAttributeNames = ["All"];

    private readonly AmazonSQSClient? _ownedClient;
    private readonly IAmazonSQS _sqsClient;
    private readonly string _queueUrl;
    private readonly string? _deadLetterQueueUrl;
    private readonly int _visibilityTimeoutSeconds;
    private readonly bool _unwrapSnsEnvelope;
    private int _disposed;

    public AwsSqsMessageSource(AwsSqsSourceOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (string.IsNullOrWhiteSpace(options.SourceName))
        {
            throw new ArgumentException("AwsSqsSourceOptions.SourceName is required.", nameof(options));
        }

        if (string.IsNullOrWhiteSpace(options.QueueUrl))
        {
            throw new ArgumentException("AwsSqsSourceOptions.QueueUrl is required.", nameof(options));
        }

        SourceName = options.SourceName.Trim();
        _queueUrl = options.QueueUrl.Trim();
        _deadLetterQueueUrl = string.IsNullOrWhiteSpace(options.DeadLetterQueueUrl)
            ? null
            : options.DeadLetterQueueUrl.Trim();
        _visibilityTimeoutSeconds = Math.Clamp(options.VisibilityTimeoutSeconds, 10, 43200);
        _unwrapSnsEnvelope = options.UnwrapSnsEnvelope;
        _ownedClient = AwsSqsClientHelper.CreateClient(
            options.Region,
            options.ServiceUrl,
            options.AccessKeyId,
            options.SecretAccessKey);
        _sqsClient = _ownedClient;
    }

    public AwsSqsMessageSource(
        string sourceName,
        string queueUrl,
        IAmazonSQS sqsClient,
        int visibilityTimeoutSeconds = 60,
        string? deadLetterQueueUrl = null,
        bool unwrapSnsEnvelope = false)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sourceName);
        ArgumentException.ThrowIfNullOrWhiteSpace(queueUrl);
        ArgumentNullException.ThrowIfNull(sqsClient);

        SourceName = sourceName.Trim();
        _queueUrl = queueUrl.Trim();
        _sqsClient = sqsClient;
        _visibilityTimeoutSeconds = Math.Clamp(visibilityTimeoutSeconds, 10, 43200);
        _deadLetterQueueUrl = string.IsNullOrWhiteSpace(deadLetterQueueUrl)
            ? null
            : deadLetterQueueUrl.Trim();
        _unwrapSnsEnvelope = unwrapSnsEnvelope;
    }

    public string SourceName { get; }

    public async Task<IReadOnlyList<IMessageLease>> ReceiveAsync(
        int maxMessages,
        TimeSpan maxWaitTime,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        if (maxMessages <= 0)
        {
            return [];
        }

        var waitSeconds = maxWaitTime <= TimeSpan.Zero
            ? 0
            : Math.Clamp((int)Math.Ceiling(maxWaitTime.TotalSeconds), 0, 20);

        try
        {
            var response = await _sqsClient
                .ReceiveMessageAsync(
                    new ReceiveMessageRequest
                    {
                        QueueUrl = _queueUrl,
                        MaxNumberOfMessages = Math.Clamp(maxMessages, 1, 10),
                        WaitTimeSeconds = waitSeconds,
                        VisibilityTimeout = _visibilityTimeoutSeconds,
                        MessageSystemAttributeNames = SystemAttributeNames,
                        MessageAttributeNames = AllMessageAttributeNames,
                    },
                    cancellationToken)
                .ConfigureAwait(false);

            if (response.Messages is null
                || response.Messages.Count == 0)
            {
                return [];
            }

            var leases = new List<IMessageLease>(response.Messages.Count);
            foreach (var message in response.Messages)
            {
                leases.Add(CreateLease(message));
            }

            return leases;
        }
        catch (AmazonSQSException ex) when (AwsSqsClientHelper.IsTransientError(ex))
        {
            throw new TransientBrokerException(
                SourceName,
                $"Amazon SQS transient error while receiving from '{_queueUrl}': {ex.Message}",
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

    private static int ParseDeliveryCount(Message message)
    {
        if (message.Attributes is not null
            && message.Attributes.TryGetValue("ApproximateReceiveCount", out var raw)
            && int.TryParse(raw, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed)
            && parsed > 0)
        {
            return parsed;
        }

        return 1;
    }

    private static string? GetHeaderValue(
        Dictionary<string, string> headers,
        string key) =>
        headers.TryGetValue(key, out var value) && !string.IsNullOrWhiteSpace(value)
            ? value.Trim()
            : null;

    private static Dictionary<string, string> ExtractHeaders(Message message)
    {
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (message.MessageAttributes is null)
        {
            return headers;
        }

        foreach (var pair in message.MessageAttributes.Where(static kv => !string.IsNullOrWhiteSpace(kv.Key)
                                                                          && !string.IsNullOrWhiteSpace(
                                                                              kv.Value?.StringValue)))
        {
            headers[pair.Key] = pair.Value.StringValue.Trim();
        }

        return headers;
    }

    private static bool TryUnwrapSnsEnvelope(
        string rawBody,
        Dictionary<string, string> headers,
        out string unwrappedBody,
        out string? snsMessageId,
        out string? snsSubject)
    {
        unwrappedBody = rawBody;
        snsMessageId = null;
        snsSubject = null;

        if (string.IsNullOrWhiteSpace(rawBody)
            || rawBody[0] != '{')
        {
            return false;
        }

        try
        {
            using var doc = JsonDocument.Parse(rawBody);
            var root = doc.RootElement;
            if (root.ValueKind != JsonValueKind.Object)
            {
                return false;
            }

            if (!root.TryGetProperty("Type", out var typeProp)
                || typeProp.ValueKind != JsonValueKind.String
                || !string.Equals(typeProp.GetString(), "Notification", StringComparison.Ordinal))
            {
                return false;
            }

            if (!root.TryGetProperty("TopicArn", out var topicProp)
                || topicProp.ValueKind != JsonValueKind.String
                || string.IsNullOrWhiteSpace(topicProp.GetString()))
            {
                return false;
            }

            if (!root.TryGetProperty("Message", out var messageProp)
                || messageProp.ValueKind != JsonValueKind.String)
            {
                return false;
            }

            unwrappedBody = messageProp.GetString() ?? string.Empty;

            snsMessageId = TryGetStringProperty(root, "MessageId");
            snsSubject = TryGetStringProperty(root, "Subject");

            ExtractSnsMessageAttributes(root, headers);
            return true;
        }
        catch (JsonException)
        {
            return false;
        }
    }

    private static string? TryGetStringProperty(
        JsonElement root,
        string propertyName) =>
        root.TryGetProperty(propertyName, out var prop) && prop.ValueKind == JsonValueKind.String
            ? prop.GetString()
            : null;

    private static void ExtractSnsMessageAttributes(
        JsonElement root,
        Dictionary<string, string> headers)
    {
        if (!root.TryGetProperty("MessageAttributes", out var attrsProp)
            || attrsProp.ValueKind != JsonValueKind.Object)
        {
            return;
        }

        using var enumerator = attrsProp.EnumerateObject();
        while (enumerator.MoveNext())
        {
            var attr = enumerator.Current;
            if (attr.Value.ValueKind == JsonValueKind.Object
                && attr.Value.TryGetProperty("Value", out var valProp)
                && valProp.ValueKind == JsonValueKind.String)
            {
                var strVal = valProp.GetString();
                if (!string.IsNullOrWhiteSpace(strVal))
                {
                    headers.TryAdd(attr.Name, strVal.Trim());
                }
            }
        }
    }

    private AwsSqsMessageLease CreateLease(Message message)
    {
        var rawBody = message.Body ?? string.Empty;
        var headers = ExtractHeaders(message);
        string? snsMessageId = null;
        string? snsSubject = null;

        var effectiveBody = rawBody;
        if (_unwrapSnsEnvelope
            && TryUnwrapSnsEnvelope(rawBody, headers, out var unwrapped, out snsMessageId, out snsSubject))
        {
            effectiveBody = unwrapped;
        }

        var bodyBytes = Encoding.UTF8.GetBytes(effectiveBody);
        var messageId = GetHeaderValue(headers, MessagingHeaderNames.MessageId)
                        ?? (!string.IsNullOrWhiteSpace(snsMessageId) ? snsMessageId : null)
                        ?? (!string.IsNullOrWhiteSpace(message.MessageId) ? message.MessageId : null);
        var correlationId = GetHeaderValue(headers, MessagingHeaderNames.CorrelationId);
        var subject = GetHeaderValue(headers, MessagingHeaderNames.Subject)
                      ?? (!string.IsNullOrWhiteSpace(snsSubject) ? snsSubject : null);
        var contentType = GetHeaderValue(headers, MessagingHeaderNames.ContentType);

        string? partitionKey = null;
        if (message.Attributes is not null
            && message.Attributes.TryGetValue("MessageGroupId", out var groupId)
            && !string.IsNullOrWhiteSpace(groupId))
        {
            partitionKey = groupId.Trim();
        }

        var traceParent = GetHeaderValue(headers, MessagingHeaderNames.TraceParent);
        var traceState = GetHeaderValue(headers, MessagingHeaderNames.TraceState);
        var deliveryCount = ParseDeliveryCount(message);

        return new AwsSqsMessageLease(
            _sqsClient,
            _queueUrl,
            _deadLetterQueueUrl,
            _visibilityTimeoutSeconds,
            SourceName,
            message,
            bodyBytes,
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
    private sealed class AwsSqsMessageLease(
        IAmazonSQS sqsClient,
        string queueUrl,
        string? deadLetterQueueUrl,
        int visibilityTimeoutSeconds,
        string sourceName,
        Message message,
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
        [SuppressMessage(
            "Usage",
            "CA2213:Disposable fields should be disposed",
            Justification = "IAmazonSQS lifetime is managed by the parent AwsSqsMessageSource.")]
        private readonly IAmazonSQS _sqsClient = sqsClient;

        private readonly string _queueUrl = queueUrl;
        private readonly string? _deadLetterQueueUrl = deadLetterQueueUrl;
        private readonly int _visibilityTimeoutSeconds = visibilityTimeoutSeconds;
        private readonly string _sourceName = sourceName;
        private readonly Message _message = message;
        private readonly byte[] _body = body;

        public string DeliveryId => _message.MessageId ?? _message.ReceiptHandle ?? string.Empty;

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

        public TimeSpan? RecommendedRenewInterval => TimeSpan.FromSeconds(Math.Max(5, _visibilityTimeoutSeconds / 2));

        public async Task RenewLockAsync(CancellationToken cancellationToken = default)
        {
            try
            {
                await _sqsClient
                    .ChangeMessageVisibilityAsync(
                        new ChangeMessageVisibilityRequest
                        {
                            QueueUrl = _queueUrl,
                            ReceiptHandle = _message.ReceiptHandle,
                            VisibilityTimeout = _visibilityTimeoutSeconds,
                        },
                        cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (AmazonSQSException ex) when (AwsSqsClientHelper.IsTransientError(ex))
            {
                throw new TransientBrokerException(
                    _sourceName,
                    $"Amazon SQS transient error while renewing visibility for '{DeliveryId}': {ex.Message}",
                    ex);
            }
        }

        public async Task CompleteAsync(CancellationToken cancellationToken = default)
        {
            try
            {
                await _sqsClient
                    .DeleteMessageAsync(
                        new DeleteMessageRequest
                        {
                            QueueUrl = _queueUrl,
                            ReceiptHandle = _message.ReceiptHandle,
                        },
                        cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (AmazonSQSException ex) when (AwsSqsClientHelper.IsTransientError(ex))
            {
                throw new TransientBrokerException(
                    _sourceName,
                    $"Amazon SQS transient error while deleting message '{DeliveryId}': {ex.Message}",
                    ex);
            }
        }

        public async Task AbandonAsync(
            TimeSpan? visibilityDelay = null,
            string? reason = null,
            CancellationToken cancellationToken = default)
        {
            var delaySeconds = visibilityDelay is { } delay && delay > TimeSpan.Zero
                ? Math.Clamp((int)Math.Ceiling(delay.TotalSeconds), 0, 43200)
                : 0;

            try
            {
                await _sqsClient
                    .ChangeMessageVisibilityAsync(
                        new ChangeMessageVisibilityRequest
                        {
                            QueueUrl = _queueUrl,
                            ReceiptHandle = _message.ReceiptHandle,
                            VisibilityTimeout = delaySeconds,
                        },
                        cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (AmazonSQSException ex) when (AwsSqsClientHelper.IsTransientError(ex))
            {
                throw new TransientBrokerException(
                    _sourceName,
                    $"Amazon SQS transient error while abandoning message '{DeliveryId}': {ex.Message}",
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
                if (!string.IsNullOrWhiteSpace(_deadLetterQueueUrl))
                {
                    await ForwardToDeadLetterQueueAsync(reason, description, cancellationToken).ConfigureAwait(false);
                    return;
                }

                await _sqsClient
                    .ChangeMessageVisibilityAsync(
                        new ChangeMessageVisibilityRequest
                        {
                            QueueUrl = _queueUrl,
                            ReceiptHandle = _message.ReceiptHandle,
                            VisibilityTimeout = 0,
                        },
                        cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (AmazonSQSException ex) when (AwsSqsClientHelper.IsTransientError(ex))
            {
                throw new TransientBrokerException(
                    _sourceName,
                    $"Amazon SQS transient error while dead-lettering message '{DeliveryId}': {ex.Message}",
                    ex);
            }
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        private async Task ForwardToDeadLetterQueueAsync(
            string reason,
            string? description,
            CancellationToken cancellationToken)
        {
            var sendRequest = new SendMessageRequest
            {
                QueueUrl = _deadLetterQueueUrl,
                MessageBody = _message.Body ?? string.Empty,
                MessageAttributes = new Dictionary<string, MessageAttributeValue>(StringComparer.Ordinal)
                {
                    [MessagingHeaderNames.DeadLetterReason] = new()
                    {
                        DataType = "String",
                        StringValue = reason,
                    },
                },
            };

            if (!string.IsNullOrWhiteSpace(description))
            {
                sendRequest.MessageAttributes[MessagingHeaderNames.DeadLetterDescription] = new MessageAttributeValue
                {
                    DataType = "String",
                    StringValue = description,
                };
            }

            await _sqsClient.SendMessageAsync(sendRequest, cancellationToken).ConfigureAwait(false);
            await _sqsClient
                .DeleteMessageAsync(
                    new DeleteMessageRequest
                    {
                        QueueUrl = _queueUrl,
                        ReceiptHandle = _message.ReceiptHandle,
                    },
                    cancellationToken)
                .ConfigureAwait(false);
        }
    }
#pragma warning restore S107
}
