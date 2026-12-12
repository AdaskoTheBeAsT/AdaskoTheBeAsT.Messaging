using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Azure.Messaging.ServiceBus;

namespace AdaskoTheBeAsT.Messaging.AzureServiceBus;

public sealed class AzureServiceBusMessageSource
    : IMessageSource,
        IAsyncDisposable
{
    private readonly ServiceBusClient? _ownedClient;
    private readonly ServiceBusReceiver? _ownedReceiver;
    private readonly ServiceBusReceiver _receiver;
    private readonly TimeSpan _fallbackRenewInterval;
    private int _disposed;

    public AzureServiceBusMessageSource(AzureServiceBusSourceOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (string.IsNullOrWhiteSpace(options.SourceName))
        {
            throw new ArgumentException("AzureServiceBusSourceOptions.SourceName is required.", nameof(options));
        }

        var hasQueue = !string.IsNullOrWhiteSpace(options.QueueName);
        var hasSubscription = !string.IsNullOrWhiteSpace(options.TopicName)
                              && !string.IsNullOrWhiteSpace(options.SubscriptionName);
        if (!hasQueue
            && !hasSubscription)
        {
            throw new ArgumentException(
                "Either AzureServiceBusSourceOptions.QueueName or both TopicName and SubscriptionName are required.",
                nameof(options));
        }

        SourceName = options.SourceName.Trim();
        _fallbackRenewInterval = options.FallbackRenewInterval > TimeSpan.Zero
            ? options.FallbackRenewInterval
            : TimeSpan.FromSeconds(20);
        _ownedClient = CreateServiceBusClient(options);
        var receiverOptions = new ServiceBusReceiverOptions
        {
            ReceiveMode = ServiceBusReceiveMode.PeekLock,
        };
        _ownedReceiver = hasQueue
            ? _ownedClient.CreateReceiver(options.QueueName!.Trim(), receiverOptions)
            : _ownedClient.CreateReceiver(
                options.TopicName!.Trim(),
                options.SubscriptionName!.Trim(),
                receiverOptions);
        _receiver = _ownedReceiver;
    }

    public AzureServiceBusMessageSource(
        string sourceName,
        ServiceBusReceiver receiver,
        TimeSpan? fallbackRenewInterval = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sourceName);
        ArgumentNullException.ThrowIfNull(receiver);

        SourceName = sourceName.Trim();
        _receiver = receiver;
        _fallbackRenewInterval = fallbackRenewInterval is { Ticks: > 0 } interval
            ? interval
            : TimeSpan.FromSeconds(20);
    }

    public string SourceName { get; }

    public async Task<IReadOnlyList<IMessageLease>> ReceiveAsync(
        int maxMessages,
        TimeSpan maxWaitTime,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        var batchSize = Math.Max(1, maxMessages);

        try
        {
            var messages = await _receiver
                .ReceiveMessagesAsync(batchSize, maxWaitTime, cancellationToken)
                .ConfigureAwait(false);
            if (messages is null
                || messages.Count == 0)
            {
                return [];
            }

            var leases = new List<IMessageLease>(messages.Count);
            foreach (var message in messages)
            {
                leases.Add(CreateLease(message));
            }

            return leases;
        }
        catch (ServiceBusException ex) when (ex.IsTransient)
        {
            throw new TransientBrokerException(
                SourceName,
                $"Azure Service Bus transient error while receiving messages: {ex.Message}",
                ex);
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        if (_ownedReceiver is not null)
        {
            await _ownedReceiver.DisposeAsync().ConfigureAwait(false);
        }

        if (_ownedClient is not null)
        {
            await _ownedClient.DisposeAsync().ConfigureAwait(false);
        }
    }

    private static ServiceBusClient CreateServiceBusClient(AzureServiceBusSourceOptions options)
    {
        if (!string.IsNullOrWhiteSpace(options.ConnectionString))
        {
            return new ServiceBusClient(options.ConnectionString.Trim());
        }

        if (string.IsNullOrWhiteSpace(options.FullyQualifiedNamespace))
        {
            throw new ArgumentException(
                "Either ConnectionString or FullyQualifiedNamespace is required for Azure Service Bus.",
                nameof(options));
        }

        var credential = AzureServiceBusCredentialFactory.Create(options.Credential, options.ManagedIdentityClientId);
        return new ServiceBusClient(options.FullyQualifiedNamespace.Trim(), credential);
    }

    private static Dictionary<string, string> ExtractHeaders(ServiceBusReceivedMessage message)
    {
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var pair in message.ApplicationProperties)
        {
            if (pair.Value is null)
            {
                continue;
            }

            var str = Convert.ToString(pair.Value, CultureInfo.InvariantCulture);
            if (!string.IsNullOrEmpty(str))
            {
                headers[pair.Key] = str;
            }
        }

        return headers;
    }

    private static string ResolveDeliveryId(ServiceBusReceivedMessage message)
    {
        if (!string.IsNullOrWhiteSpace(message.LockToken))
        {
            return message.LockToken;
        }

        if (!string.IsNullOrWhiteSpace(message.MessageId))
        {
            return message.MessageId;
        }

        return message.SequenceNumber.ToString(CultureInfo.InvariantCulture);
    }

    private AzureServiceBusMessageLease CreateLease(ServiceBusReceivedMessage message)
    {
        var headers = ExtractHeaders(message);
        headers.TryGetValue(MessagingHeaderNames.TraceParent, out var traceParent);
        headers.TryGetValue(MessagingHeaderNames.TraceState, out var traceState);

        var remainingLock = message.LockedUntil - DateTimeOffset.UtcNow;
        var renewInterval = remainingLock > TimeSpan.FromSeconds(10)
            ? TimeSpan.FromTicks(
                Math.Clamp(remainingLock.Ticks / 2, TimeSpan.FromSeconds(5).Ticks, TimeSpan.FromSeconds(60).Ticks))
            : _fallbackRenewInterval;

        var deliveryId = ResolveDeliveryId(message);

        return new AzureServiceBusMessageLease(
            SourceName,
            _receiver,
            message,
            deliveryId,
            headers,
            string.IsNullOrWhiteSpace(traceParent) ? null : traceParent.Trim(),
            string.IsNullOrWhiteSpace(traceState) ? null : traceState.Trim(),
            renewInterval);
    }

#pragma warning disable S107 // Internal message lease captures broker envelope metadata and callbacks.
    private sealed class AzureServiceBusMessageLease(
        string sourceName,
        ServiceBusReceiver receiver,
        ServiceBusReceivedMessage message,
        string deliveryId,
        IReadOnlyDictionary<string, string> headers,
        string? traceParent,
        string? traceState,
        TimeSpan? recommendedRenewInterval)
        : IMessageLease
    {
        private readonly string _sourceName = sourceName;

        [SuppressMessage(
            "Usage",
            "CA2213:Disposable fields should be disposed",
            Justification = "ServiceBusReceiver lifetime is managed by the parent AzureServiceBusMessageSource.")]
        private readonly ServiceBusReceiver _receiver = receiver;

        private readonly ServiceBusReceivedMessage _message = message;

        public string DeliveryId { get; } = deliveryId;

        public int DeliveryCount => Math.Max(1, _message.DeliveryCount);

        public ReadOnlyMemory<byte> Body => _message.Body.ToMemory();

        public string? MessageId => string.IsNullOrWhiteSpace(_message.MessageId) ? null : _message.MessageId;

        public string? CorrelationId =>
            string.IsNullOrWhiteSpace(_message.CorrelationId) ? null : _message.CorrelationId;

        public string? Subject => string.IsNullOrWhiteSpace(_message.Subject) ? null : _message.Subject;

        public string? ContentType => string.IsNullOrWhiteSpace(_message.ContentType) ? null : _message.ContentType;

        public string? PartitionKey => ResolvePartitionKey(_message);

        public IReadOnlyDictionary<string, string> Headers { get; } = headers;

        public string? TraceParent { get; } = traceParent;

        public string? TraceState { get; } = traceState;

        public TimeSpan? RecommendedRenewInterval { get; } = recommendedRenewInterval;

        public async Task RenewLockAsync(CancellationToken cancellationToken = default)
        {
            try
            {
                await _receiver.RenewMessageLockAsync(_message, cancellationToken).ConfigureAwait(false);
            }
            catch (ServiceBusException ex) when (ex.IsTransient)
            {
                throw new TransientBrokerException(
                    _sourceName,
                    $"Azure Service Bus transient error while renewing lock for '{DeliveryId}': {ex.Message}",
                    ex);
            }
        }

        public async Task CompleteAsync(CancellationToken cancellationToken = default)
        {
            try
            {
                await _receiver.CompleteMessageAsync(_message, cancellationToken).ConfigureAwait(false);
            }
            catch (ServiceBusException ex) when (ex.IsTransient)
            {
                throw new TransientBrokerException(
                    _sourceName,
                    $"Azure Service Bus transient error while completing '{DeliveryId}': {ex.Message}",
                    ex);
            }
        }

        public async Task AbandonAsync(
            TimeSpan? visibilityDelay = null,
            string? reason = null,
            CancellationToken cancellationToken = default)
        {
            Dictionary<string, object>? propsToModify = null;
            if (!string.IsNullOrWhiteSpace(reason))
            {
                propsToModify = new Dictionary<string, object>(StringComparer.Ordinal)
                {
                    ["abandon-reason"] = reason,
                };
            }

            try
            {
                await _receiver.AbandonMessageAsync(_message, propsToModify, cancellationToken).ConfigureAwait(false);
            }
            catch (ServiceBusException ex) when (ex.IsTransient)
            {
                throw new TransientBrokerException(
                    _sourceName,
                    $"Azure Service Bus transient error while abandoning '{DeliveryId}': {ex.Message}",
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
                await _receiver
                    .DeadLetterMessageAsync(
                        _message,
                        deadLetterReason: reason,
                        deadLetterErrorDescription: description,
                        cancellationToken: cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (ServiceBusException ex) when (ex.IsTransient)
            {
                throw new TransientBrokerException(
                    _sourceName,
                    $"Azure Service Bus transient error while dead-lettering '{DeliveryId}': {ex.Message}",
                    ex);
            }
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        private static string? ResolvePartitionKey(ServiceBusReceivedMessage message)
        {
            if (!string.IsNullOrWhiteSpace(message.PartitionKey))
            {
                return message.PartitionKey;
            }

            return string.IsNullOrWhiteSpace(message.SessionId) ? null : message.SessionId;
        }
    }
#pragma warning restore S107
}
