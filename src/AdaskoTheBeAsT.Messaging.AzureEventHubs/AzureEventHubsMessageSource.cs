using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Azure.Messaging.EventHubs;
using Azure.Messaging.EventHubs.Consumer;
using Azure.Messaging.EventHubs.Processor;
using Azure.Messaging.EventHubs.Producer;
using Azure.Storage.Blobs;

namespace AdaskoTheBeAsT.Messaging.AzureEventHubs;

public sealed class AzureEventHubsMessageSource
    : IMessageSource,
        IAsyncDisposable
{
    private readonly AzureEventHubsSourceOptions? _options;
    private readonly string _eventHubName;

    private readonly Func<byte[], IReadOnlyDictionary<string, object>?, string, string?, CancellationToken, Task>?
        _deadLetterOverride;

    private readonly SemaphoreSlim _initGate = new(1, 1);
    private readonly Channel<DeliveredEventHubMessage> _deliveryBuffer;
    private readonly ConcurrentQueue<DeliveredEventHubMessage> _retryQueue = new();

    private EventProcessorClient? _processorClient;
    private EventHubProducerClient? _deadLetterProducer;
    private bool _started;
    private int _disposed;

    public AzureEventHubsMessageSource(AzureEventHubsSourceOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (string.IsNullOrWhiteSpace(options.SourceName))
        {
            throw new ArgumentException("AzureEventHubsSourceOptions.SourceName is required.", nameof(options));
        }

        if (string.IsNullOrWhiteSpace(options.ConnectionString)
            && string.IsNullOrWhiteSpace(options.FullyQualifiedNamespace))
        {
            throw new ArgumentException(
                "Either AzureEventHubsSourceOptions.ConnectionString or FullyQualifiedNamespace is required.",
                nameof(options));
        }

        if (string.IsNullOrWhiteSpace(options.EventHubName))
        {
            throw new ArgumentException("AzureEventHubsSourceOptions.EventHubName is required.", nameof(options));
        }

        if (string.IsNullOrWhiteSpace(options.CheckpointStorageConnectionString)
            && string.IsNullOrWhiteSpace(options.CheckpointBlobContainerUri))
        {
            throw new ArgumentException(
                "Either AzureEventHubsSourceOptions.CheckpointStorageConnectionString or CheckpointBlobContainerUri is required.",
                nameof(options));
        }

        SourceName = options.SourceName.Trim();
        _options = options;
        _eventHubName = options.EventHubName.Trim();
        _deliveryBuffer = CreateBuffer(options.PrefetchCount);
    }

    internal AzureEventHubsMessageSource(
        string sourceName,
        string eventHubName,
        Func<byte[], IReadOnlyDictionary<string, object>?, string, string?, CancellationToken, Task>?
            deadLetterOverride = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sourceName);
        ArgumentException.ThrowIfNullOrWhiteSpace(eventHubName);

        SourceName = sourceName.Trim();
        _eventHubName = eventHubName.Trim();
        _deadLetterOverride = deadLetterOverride;
        _started = true;
        _deliveryBuffer = CreateBuffer(32);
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

        await EnsureStartedAsync(cancellationToken).ConfigureAwait(false);

        var leases = new List<IMessageLease>(Math.Min(maxMessages, 32));
        DrainRetriesAndBuffer(leases, maxMessages);
        if (leases.Count > 0)
        {
            return leases;
        }

        var wait = maxWaitTime > TimeSpan.Zero ? maxWaitTime : TimeSpan.FromMilliseconds(100);
        using var waitCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        waitCts.CancelAfter(wait);

        try
        {
            if (await _deliveryBuffer.Reader.WaitToReadAsync(waitCts.Token).ConfigureAwait(false))
            {
                DrainRetriesAndBuffer(leases, maxMessages);
            }
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            return leases;
        }

        return leases;
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _deliveryBuffer.Writer.TryComplete();

        await _initGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        try
        {
            var processor = _processorClient;
            _processorClient = null;
            if (processor is not null)
            {
                try
                {
                    await processor.StopProcessingAsync(CancellationToken.None).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is EventHubsException or ObjectDisposedException
                                               or InvalidOperationException)
                {
                    Trace.WriteLine($"Ignored Azure Event Hubs processor stop error during disposal: {ex.Message}");
                }
            }

            var dlq = _deadLetterProducer;
            _deadLetterProducer = null;
            if (dlq is not null)
            {
                await dlq.DisposeAsync().ConfigureAwait(false);
            }
        }
        finally
        {
            _initGate.Release();
        }

        _initGate.Dispose();
    }

#pragma warning disable S107 // Test helper constructs a full delivered event envelope.
    internal ValueTask EnqueueForTestingAsync(
        string partitionId,
        long sequenceNumber,
        byte[] body,
        Dictionary<string, object>? properties,
        string? messageId,
        Func<CancellationToken, Task> checkpointAsync,
        string? correlationId = null,
        string? contentType = null,
        string? partitionKey = null,
        CancellationToken cancellationToken = default) =>
        _deliveryBuffer.Writer.WriteAsync(
            new DeliveredEventHubMessage(
                partitionId,
                sequenceNumber,
                body,
                properties,
                messageId,
                correlationId,
                contentType,
                partitionKey,
                checkpointAsync,
                1),
            cancellationToken);
#pragma warning restore S107

    private static Channel<DeliveredEventHubMessage> CreateBuffer(int prefetchCount)
    {
        var capacity = Math.Max(32, Math.Clamp(prefetchCount, 1, 1024) * 2);
        return Channel.CreateBounded<DeliveredEventHubMessage>(
            new BoundedChannelOptions(capacity)
            {
                SingleReader = false,
                SingleWriter = false,
                FullMode = BoundedChannelFullMode.Wait,
            });
    }

    private static Dictionary<string, string> ConvertProperties(Dictionary<string, object>? properties)
    {
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (properties is null)
        {
            return headers;
        }

        foreach (var pair in properties)
        {
            if (pair.Value is null)
            {
                continue;
            }

            var value = Convert.ToString(pair.Value, CultureInfo.InvariantCulture);
            if (!string.IsNullOrEmpty(value))
            {
                headers[pair.Key] = value;
            }
        }

        return headers;
    }

    private static BlobContainerClient CreateCheckpointContainerClient(AzureEventHubsSourceOptions opts)
    {
        if (!string.IsNullOrWhiteSpace(opts.CheckpointStorageConnectionString))
        {
            var containerName = string.IsNullOrWhiteSpace(opts.CheckpointBlobContainerName)
                ? "messaging-eventhubs-checkpoints"
                : opts.CheckpointBlobContainerName.Trim();
            return new BlobContainerClient(opts.CheckpointStorageConnectionString.Trim(), containerName);
        }

        var credential = AzureEventHubsCredentialFactory.Create(opts.Credential, opts.ManagedIdentityClientId);
        return new BlobContainerClient(new Uri(opts.CheckpointBlobContainerUri!.Trim(), UriKind.Absolute), credential);
    }

    private static EventProcessorClient CreateProcessorClient(
        AzureEventHubsSourceOptions opts,
        BlobContainerClient checkpointClient)
    {
        var consumerGroup = string.IsNullOrWhiteSpace(opts.ConsumerGroup)
            ? EventHubConsumerClient.DefaultConsumerGroupName
            : opts.ConsumerGroup.Trim();
        var processorOptions = new EventProcessorClientOptions
        {
            PrefetchCount = Math.Clamp(opts.PrefetchCount, 1, 1024),
            ConnectionOptions = new EventHubConnectionOptions
            {
                TransportType = opts.UseWebSockets
                    ? EventHubsTransportType.AmqpWebSockets
                    : EventHubsTransportType.AmqpTcp,
            },
        };

        if (!string.IsNullOrWhiteSpace(opts.ConnectionString))
        {
            return new EventProcessorClient(
                checkpointClient,
                consumerGroup,
                opts.ConnectionString.Trim(),
                opts.EventHubName.Trim(),
                processorOptions);
        }

        var credential = AzureEventHubsCredentialFactory.Create(opts.Credential, opts.ManagedIdentityClientId);
        return new EventProcessorClient(
            checkpointClient,
            consumerGroup,
            opts.FullyQualifiedNamespace!.Trim(),
            opts.EventHubName.Trim(),
            credential,
            processorOptions);
    }

    private static Task OnProcessErrorAsync(ProcessErrorEventArgs args)
    {
        Trace.WriteLine(
            $"Azure Event Hubs processor error on partition '{args.PartitionId}' ({args.Operation}): {args.Exception.Message}");
        return Task.CompletedTask;
    }

    private static EventHubProducerClient CreateDeadLetterProducerClient(AzureEventHubsSourceOptions opts)
    {
        var producerOptions = new EventHubProducerClientOptions
        {
            ConnectionOptions = new EventHubConnectionOptions
            {
                TransportType = opts.UseWebSockets
                    ? EventHubsTransportType.AmqpWebSockets
                    : EventHubsTransportType.AmqpTcp,
            },
        };

        var connString = !string.IsNullOrWhiteSpace(opts.DeadLetterConnectionString)
            ? opts.DeadLetterConnectionString.Trim()
            : opts.ConnectionString?.Trim();

        if (!string.IsNullOrWhiteSpace(connString))
        {
            return new EventHubProducerClient(connString, opts.DeadLetterEventHubName!.Trim(), producerOptions);
        }

        var credential = AzureEventHubsCredentialFactory.Create(opts.Credential, opts.ManagedIdentityClientId);
        return new EventHubProducerClient(
            opts.FullyQualifiedNamespace!.Trim(),
            opts.DeadLetterEventHubName!.Trim(),
            credential,
            producerOptions);
    }

    private void DrainRetriesAndBuffer(
        List<IMessageLease> leases,
        int maxMessages)
    {
        while (leases.Count < maxMessages
               && _retryQueue.TryDequeue(out var retry))
        {
            leases.Add(CreateLease(retry));
        }

        while (leases.Count < maxMessages
               && _deliveryBuffer.Reader.TryRead(out var item))
        {
            leases.Add(CreateLease(item));
        }
    }

    private async Task EnsureStartedAsync(CancellationToken cancellationToken)
    {
        if (_started)
        {
            return;
        }

        await _initGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_started)
            {
                return;
            }

            var opts = _options!;
            var checkpointClient = CreateCheckpointContainerClient(opts);
            if (opts.CreateCheckpointContainerIfMissing)
            {
                await checkpointClient.CreateIfNotExistsAsync(cancellationToken: cancellationToken)
                    .ConfigureAwait(false);
            }

            if (!string.IsNullOrWhiteSpace(opts.DeadLetterEventHubName))
            {
                _deadLetterProducer = CreateDeadLetterProducerClient(opts);
            }

            var processor = CreateProcessorClient(opts, checkpointClient);
            processor.ProcessEventAsync += OnProcessEventAsync;
            processor.ProcessErrorAsync += OnProcessErrorAsync;

            await processor.StartProcessingAsync(cancellationToken).ConfigureAwait(false);
            _processorClient = processor;
            _started = true;
        }
        catch (EventHubsException ex) when (ex.IsTransient)
        {
            throw new TransientBrokerException(
                SourceName,
                $"Azure Event Hubs transient error while starting processor for '{_eventHubName}': {ex.Message}",
                ex);
        }
        finally
        {
            _initGate.Release();
        }
    }

    private async Task OnProcessEventAsync(ProcessEventArgs args)
    {
        if (!args.HasEvent
            || args.Data is null)
        {
            return;
        }

        var body = args.Data.EventBody.ToArray();
        Dictionary<string, object>? propsCopy = null;
        if (args.Data.Properties is { Count: > 0 } existing)
        {
            propsCopy = new Dictionary<string, object>(existing, StringComparer.OrdinalIgnoreCase);
        }

        var delivered = new DeliveredEventHubMessage(
            args.Partition.PartitionId,
            args.Data.SequenceNumber,
            body,
            propsCopy,
            args.Data.MessageId,
            args.Data.CorrelationId,
            args.Data.ContentType,
            args.Data.PartitionKey,
            ct => args.UpdateCheckpointAsync(ct),
            1);

        try
        {
            await _deliveryBuffer.Writer.WriteAsync(delivered, args.CancellationToken).ConfigureAwait(false);
        }
        catch (ChannelClosedException ex)
        {
            Trace.WriteLine($"Ignored late Azure Event Hubs event after channel close: {ex.Message}");
        }
    }

    private AzureEventHubsMessageLease CreateLease(DeliveredEventHubMessage delivered)
    {
        var headers = ConvertProperties(delivered.Properties);
        headers.TryGetValue(MessagingHeaderNames.TraceParent, out var traceParent);
        headers.TryGetValue(MessagingHeaderNames.TraceState, out var traceState);
        headers.TryGetValue(MessagingHeaderNames.Subject, out var subject);

        var deliveryId = !string.IsNullOrWhiteSpace(delivered.MessageId)
            ? delivered.MessageId
            : string.Create(
                CultureInfo.InvariantCulture,
                $"{_eventHubName}[{delivered.PartitionId}]@{delivered.SequenceNumber}");

        return new AzureEventHubsMessageLease(
            deliveryId,
            delivered.DeliveryCount,
            delivered.Body,
            string.IsNullOrWhiteSpace(delivered.MessageId) ? null : delivered.MessageId,
            string.IsNullOrWhiteSpace(delivered.CorrelationId) ? null : delivered.CorrelationId,
            string.IsNullOrWhiteSpace(subject) ? null : subject.Trim(),
            string.IsNullOrWhiteSpace(delivered.ContentType) ? null : delivered.ContentType,
            string.IsNullOrWhiteSpace(delivered.PartitionKey) ? delivered.PartitionId : delivered.PartitionKey,
            headers,
            string.IsNullOrWhiteSpace(traceParent) ? null : traceParent.Trim(),
            string.IsNullOrWhiteSpace(traceState) ? null : traceState.Trim(),
            ct => CheckpointAsync(delivered, ct),
            () => RequeueLocally(delivered),
            (
                reason,
                description,
                ct) => DeadLetterDeliveryAsync(delivered, reason, description, ct));
    }

    private void RequeueLocally(DeliveredEventHubMessage delivered)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        _retryQueue.Enqueue(
            delivered with
            {
                DeliveryCount = delivered.DeliveryCount + 1,
            });
    }

    private async Task CheckpointAsync(
        DeliveredEventHubMessage delivered,
        CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        try
        {
            await delivered.CheckpointAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (EventHubsException ex) when (ex.IsTransient)
        {
            throw new TransientBrokerException(
                SourceName,
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Azure Event Hubs transient error while checkpointing partition '{delivered.PartitionId}' seq {delivered.SequenceNumber}: {ex.Message}"),
                ex);
        }
    }

    private async Task DeadLetterDeliveryAsync(
        DeliveredEventHubMessage delivered,
        string reason,
        string? description,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(reason);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        if (_deadLetterOverride is not null)
        {
            await _deadLetterOverride(
                    delivered.Body,
                    delivered.Properties,
                    reason,
                    description,
                    cancellationToken)
                .ConfigureAwait(false);
        }
        else if (_deadLetterProducer is not null)
        {
            var dlqEvent = new EventData(delivered.Body)
            {
                ContentType = delivered.ContentType ?? "application/json",
                MessageId = delivered.MessageId,
                CorrelationId = delivered.CorrelationId,
            };
            if (delivered.Properties is not null)
            {
                foreach (var pair in delivered.Properties)
                {
                    dlqEvent.Properties[pair.Key] = pair.Value;
                }
            }

            dlqEvent.Properties[MessagingHeaderNames.DeadLetterReason] = reason;
            if (!string.IsNullOrWhiteSpace(description))
            {
                dlqEvent.Properties[MessagingHeaderNames.DeadLetterDescription] = description;
            }

            try
            {
                await _deadLetterProducer.SendAsync([dlqEvent], cancellationToken).ConfigureAwait(false);
            }
            catch (EventHubsException ex) when (ex.IsTransient)
            {
                throw new TransientBrokerException(
                    SourceName,
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"Azure Event Hubs transient error while dead-lettering seq {delivered.SequenceNumber}: {ex.Message}"),
                    ex);
            }
        }

        await CheckpointAsync(delivered, cancellationToken).ConfigureAwait(false);
    }

    private sealed record DeliveredEventHubMessage(
        string PartitionId,
        long SequenceNumber,
        byte[] Body,
        Dictionary<string, object>? Properties,
        string? MessageId,
        string? CorrelationId,
        string? ContentType,
        string? PartitionKey,
        Func<CancellationToken, Task> CheckpointAsync,
        int DeliveryCount);

#pragma warning disable S107 // Internal message lease captures broker envelope metadata and callbacks.
    private sealed class AzureEventHubsMessageLease(
        string deliveryId,
        int deliveryCount,
        ReadOnlyMemory<byte> body,
        string? messageId,
        string? correlationId,
        string? subject,
        string? contentType,
        string? partitionKey,
        IReadOnlyDictionary<string, string> headers,
        string? traceParent,
        string? traceState,
        Func<CancellationToken, Task> completeAsync,
        Action abandonAction,
        Func<string, string?, CancellationToken, Task> deadLetterAsync)
        : IMessageLease
    {
        private readonly Func<CancellationToken, Task> _completeAsync = completeAsync;
        private readonly Action _abandonAction = abandonAction;
        private readonly Func<string, string?, CancellationToken, Task> _deadLetterAsync = deadLetterAsync;

        public string DeliveryId { get; } = deliveryId;

        public int DeliveryCount { get; } = deliveryCount;

        public ReadOnlyMemory<byte> Body { get; } = body;

        public string? MessageId { get; } = messageId;

        public string? CorrelationId { get; } = correlationId;

        public string? Subject { get; } = subject;

        public string? ContentType { get; } = contentType;

        public string? PartitionKey { get; } = partitionKey;

        public IReadOnlyDictionary<string, string> Headers { get; } = headers;

        public string? TraceParent { get; } = traceParent;

        public string? TraceState { get; } = traceState;

        public TimeSpan? RecommendedRenewInterval => TimeSpan.Zero;

        public Task RenewLockAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task CompleteAsync(CancellationToken cancellationToken = default) => _completeAsync(cancellationToken);

        public Task AbandonAsync(
            TimeSpan? visibilityDelay = null,
            string? reason = null,
            CancellationToken cancellationToken = default)
        {
            _abandonAction();
            return Task.CompletedTask;
        }

        public Task DeadLetterAsync(
            string reason,
            string? description = null,
            CancellationToken cancellationToken = default) =>
            _deadLetterAsync(reason, description, cancellationToken);

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
#pragma warning restore S107
}
