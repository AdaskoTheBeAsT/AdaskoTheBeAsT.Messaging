using System;
using System.Collections.Generic;
using System.Globalization;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Azure;
using Azure.Storage.Queues;
using Azure.Storage.Queues.Models;

namespace AdaskoTheBeAsT.Messaging.AzureStorageQueue;

public sealed class AzureStorageQueueMessageSource : IMessageSource
{
    private static readonly IReadOnlyDictionary<string, string> EmptyHeaders =
        new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

    private readonly QueueClient _queueClient;
    private readonly QueueClient? _deadLetterQueueClient;
    private readonly TimeSpan _visibilityTimeout;
    private readonly TimeSpan _renewInterval;
    private readonly bool _base64DecodePayload;

    public AzureStorageQueueMessageSource(AzureStorageQueueSourceOptions options)
        : this(
            ValidateSourceName(options),
            CreateQueueClient(options, isDeadLetter: false)!,
            CreateQueueClient(options, isDeadLetter: true),
            options.VisibilityTimeout,
            options.RenewInterval,
            options.Base64DecodePayload)
    {
    }

    public AzureStorageQueueMessageSource(
        string sourceName,
        QueueClient queueClient,
        QueueClient? deadLetterQueueClient = null,
        TimeSpan? visibilityTimeout = null,
        TimeSpan? renewInterval = null,
        bool base64DecodePayload = false)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sourceName);
        ArgumentNullException.ThrowIfNull(queueClient);

        SourceName = sourceName.Trim();
        _queueClient = queueClient;
        _deadLetterQueueClient = deadLetterQueueClient;
        _visibilityTimeout = visibilityTimeout is { Ticks: > 0 } vt ? vt : TimeSpan.FromSeconds(60);
        _renewInterval = renewInterval is { Ticks: > 0 } ri ? ri : TimeSpan.FromSeconds(20);
        _base64DecodePayload = base64DecodePayload;
    }

    public string SourceName { get; }

    public async Task<IReadOnlyList<IMessageLease>> ReceiveAsync(
        int maxMessages,
        TimeSpan maxWaitTime,
        CancellationToken cancellationToken = default)
    {
        var batchSize = Math.Clamp(maxMessages, 1, 32);

        try
        {
            var response = await _queueClient
                .ReceiveMessagesAsync(batchSize, _visibilityTimeout, cancellationToken)
                .ConfigureAwait(false);
            var messages = response.Value;
            if (messages is null
                || messages.Length == 0)
            {
                return [];
            }

            var leases = new List<IMessageLease>(messages.Length);
            foreach (var message in messages)
            {
                leases.Add(CreateLease(message));
            }

            return leases;
        }
        catch (RequestFailedException ex) when (AzureStorageQueueCredentialFactory.IsTransientStatusCode(ex.Status))
        {
            throw new TransientBrokerException(
                SourceName,
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Azure Storage Queue transient error (HTTP {ex.Status}) while receiving messages: {ex.Message}"),
                ex);
        }
    }

    private static string ValidateSourceName(AzureStorageQueueSourceOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (string.IsNullOrWhiteSpace(options.SourceName))
        {
            throw new ArgumentException("AzureStorageQueueSourceOptions.SourceName is required.", nameof(options));
        }

        return options.SourceName.Trim();
    }

    private static QueueClient? CreateQueueClient(
        AzureStorageQueueSourceOptions options,
        bool isDeadLetter)
    {
        var queueUri = isDeadLetter ? options.DeadLetterQueueUri : options.QueueUri;
        var queueName = isDeadLetter ? options.DeadLetterQueueName : options.QueueName;

        if (!string.IsNullOrWhiteSpace(queueUri))
        {
            var credential = AzureStorageQueueCredentialFactory.Create(
                options.Credential,
                options.ManagedIdentityClientId);
            return new QueueClient(new Uri(queueUri.Trim(), UriKind.Absolute), credential);
        }

        if (!string.IsNullOrWhiteSpace(options.ConnectionString)
            && !string.IsNullOrWhiteSpace(queueName))
        {
            return new QueueClient(options.ConnectionString.Trim(), queueName.Trim());
        }

        if (isDeadLetter)
        {
            return null;
        }

        throw new ArgumentException(
            "Either QueueUri or ConnectionString + QueueName is required for Azure Storage Queue source.",
            nameof(options));
    }

    private AzureStorageQueueMessageLease CreateLease(QueueMessage message)
    {
        var rawText = message.MessageText ?? string.Empty;
        ReadOnlyMemory<byte> body;
        if (_base64DecodePayload
            && !string.IsNullOrEmpty(rawText))
        {
            try
            {
                body = Convert.FromBase64String(rawText);
            }
            catch (FormatException)
            {
                body = Encoding.UTF8.GetBytes(rawText);
            }
        }
        else
        {
            body = message.Body is not null
                ? message.Body.ToMemory()
                : Encoding.UTF8.GetBytes(rawText);
        }

        return new AzureStorageQueueMessageLease(
            SourceName,
            _queueClient,
            _deadLetterQueueClient,
            message.MessageId,
            message.PopReceipt,
            rawText,
            body,
            (int)Math.Clamp(message.DequeueCount, 1L, int.MaxValue),
            _visibilityTimeout,
            _renewInterval);
    }

#pragma warning disable S107 // Internal message lease captures broker envelope metadata and callbacks.
    private sealed class AzureStorageQueueMessageLease(
        string sourceName,
        QueueClient queueClient,
        QueueClient? deadLetterQueueClient,
        string messageId,
        string initialPopReceipt,
        string rawMessageText,
        ReadOnlyMemory<byte> body,
        int deliveryCount,
        TimeSpan visibilityTimeout,
        TimeSpan renewInterval)
        : IMessageLease
    {
        private readonly string _sourceName = sourceName;
        private readonly QueueClient _queueClient = queueClient;
        private readonly QueueClient? _deadLetterQueueClient = deadLetterQueueClient;
        private readonly string _rawMessageText = rawMessageText;
        private readonly TimeSpan _visibilityTimeout = visibilityTimeout;
        private string _popReceipt = initialPopReceipt;

        public string DeliveryId { get; } = messageId;

        public int DeliveryCount { get; } = deliveryCount;

        public ReadOnlyMemory<byte> Body { get; } = body;

        public string? MessageId => DeliveryId;

        public string? CorrelationId => null;

        public string? Subject => null;

        public string? ContentType => null;

        public string? PartitionKey => null;

        public IReadOnlyDictionary<string, string> Headers => EmptyHeaders;

        public string? TraceParent => null;

        public string? TraceState => null;

        public TimeSpan? RecommendedRenewInterval { get; } = renewInterval;

        public async Task RenewLockAsync(CancellationToken cancellationToken = default)
        {
            try
            {
                var updated = await _queueClient
                    .UpdateMessageAsync(
                        DeliveryId,
                        _popReceipt,
                        visibilityTimeout: _visibilityTimeout,
                        cancellationToken: cancellationToken)
                    .ConfigureAwait(false);
                _popReceipt = updated.Value.PopReceipt;
            }
            catch (RequestFailedException ex) when (AzureStorageQueueCredentialFactory.IsTransientStatusCode(ex.Status))
            {
                throw new TransientBrokerException(
                    _sourceName,
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"Azure Storage Queue transient error (HTTP {ex.Status}) while renewing message '{DeliveryId}': {ex.Message}"),
                    ex);
            }
        }

        public async Task CompleteAsync(CancellationToken cancellationToken = default)
        {
            try
            {
                using var response = await _queueClient
                    .DeleteMessageAsync(DeliveryId, _popReceipt, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (RequestFailedException ex) when (AzureStorageQueueCredentialFactory.IsTransientStatusCode(ex.Status))
            {
                throw new TransientBrokerException(
                    _sourceName,
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"Azure Storage Queue transient error (HTTP {ex.Status}) while deleting message '{DeliveryId}': {ex.Message}"),
                    ex);
            }
        }

        public async Task AbandonAsync(
            TimeSpan? visibilityDelay = null,
            string? reason = null,
            CancellationToken cancellationToken = default)
        {
            var delay = visibilityDelay is { Ticks: >= 0 } d ? d : TimeSpan.Zero;
            try
            {
                var updated = await _queueClient
                    .UpdateMessageAsync(
                        DeliveryId,
                        _popReceipt,
                        visibilityTimeout: delay,
                        cancellationToken: cancellationToken)
                    .ConfigureAwait(false);
                _popReceipt = updated.Value.PopReceipt;
            }
            catch (RequestFailedException ex) when (AzureStorageQueueCredentialFactory.IsTransientStatusCode(ex.Status))
            {
                throw new TransientBrokerException(
                    _sourceName,
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"Azure Storage Queue transient error (HTTP {ex.Status}) while abandoning message '{DeliveryId}': {ex.Message}"),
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
                if (_deadLetterQueueClient is not null)
                {
                    await _deadLetterQueueClient
                        .SendMessageAsync(_rawMessageText, cancellationToken)
                        .ConfigureAwait(false);
                }

                using var response = await _queueClient
                    .DeleteMessageAsync(DeliveryId, _popReceipt, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (RequestFailedException ex) when (AzureStorageQueueCredentialFactory.IsTransientStatusCode(ex.Status))
            {
                throw new TransientBrokerException(
                    _sourceName,
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"Azure Storage Queue transient error (HTTP {ex.Status}) while dead-lettering message '{DeliveryId}': {ex.Message}"),
                    ex);
            }
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
#pragma warning restore S107
}
