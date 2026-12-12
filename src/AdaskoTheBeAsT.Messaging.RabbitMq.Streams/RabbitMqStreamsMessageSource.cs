using System;
using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.AMQP;
using RabbitMQ.Stream.Client.Reliable;

namespace AdaskoTheBeAsT.Messaging.RabbitMq.Streams;

public sealed class RabbitMqStreamsMessageSource
    : IMessageSource,
        IAsyncDisposable
{
    private readonly RabbitMqStreamsSourceOptions? _options;
    private readonly string _stream;
    private readonly string _consumerName;
    private readonly string? _deadLetterStream;
    private readonly Func<ulong, CancellationToken, Task>? _storeOffsetOverride;

    private readonly Func<byte[], IReadOnlyDictionary<string, object>?, string, string?, CancellationToken, Task>?
        _deadLetterOverride;

    private readonly SemaphoreSlim _initGate = new(1, 1);
    private readonly Channel<DeliveredStreamMessage> _deliveryBuffer;
    private readonly ConcurrentQueue<DeliveredStreamMessage> _retryQueue = new();

    private StreamSystem? _streamSystem;
    private Consumer? _consumer;
    private Producer? _deadLetterProducer;
    private bool _initialized;
    private int _disposed;

    public RabbitMqStreamsMessageSource(RabbitMqStreamsSourceOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (string.IsNullOrWhiteSpace(options.SourceName))
        {
            throw new ArgumentException("RabbitMqStreamsSourceOptions.SourceName is required.", nameof(options));
        }

        if (string.IsNullOrWhiteSpace(options.HostName))
        {
            throw new ArgumentException("RabbitMqStreamsSourceOptions.HostName is required.", nameof(options));
        }

        if (string.IsNullOrWhiteSpace(options.Stream))
        {
            throw new ArgumentException("RabbitMqStreamsSourceOptions.Stream is required.", nameof(options));
        }

        if (string.IsNullOrWhiteSpace(options.ConsumerName))
        {
            throw new ArgumentException("RabbitMqStreamsSourceOptions.ConsumerName is required.", nameof(options));
        }

        SourceName = options.SourceName.Trim();
        _options = options;
        _stream = options.Stream.Trim();
        _consumerName = options.ConsumerName.Trim();
        _deadLetterStream = string.IsNullOrWhiteSpace(options.DeadLetterStream)
            ? null
            : options.DeadLetterStream.Trim();
        var credits = options.InitialCredits > 0 ? options.InitialCredits : (ushort)16;
        _deliveryBuffer = CreateBuffer(credits);
    }

    internal RabbitMqStreamsMessageSource(
        string sourceName,
        string stream,
        string consumerName,
        Func<ulong, CancellationToken, Task> storeOffsetOverride,
        Func<byte[], IReadOnlyDictionary<string, object>?, string, string?, CancellationToken, Task>?
            deadLetterOverride = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sourceName);
        ArgumentException.ThrowIfNullOrWhiteSpace(stream);
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerName);
        ArgumentNullException.ThrowIfNull(storeOffsetOverride);

        SourceName = sourceName.Trim();
        _stream = stream.Trim();
        _consumerName = consumerName.Trim();
        _storeOffsetOverride = storeOffsetOverride;
        _deadLetterOverride = deadLetterOverride;
        _initialized = true;
        _deliveryBuffer = CreateBuffer(16);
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

        await EnsureInitializedAsync(cancellationToken).ConfigureAwait(false);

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
            var streamConsumer = _consumer;
            _consumer = null;
            if (streamConsumer is not null)
            {
                await CloseSafelyAsync(() => streamConsumer.Close(), "stream consumer").ConfigureAwait(false);
            }

            var dlqProducer = _deadLetterProducer;
            _deadLetterProducer = null;
            if (dlqProducer is not null)
            {
                await CloseSafelyAsync(() => dlqProducer.Close(), "dead-letter producer").ConfigureAwait(false);
            }

            var system = _streamSystem;
            _streamSystem = null;
            if (system is not null)
            {
                await CloseSafelyAsync(() => system.Close(), "stream system").ConfigureAwait(false);
                await system.DisposeAsync().ConfigureAwait(false);
            }
        }
        finally
        {
            _initGate.Release();
        }

        _initGate.Dispose();
    }

#pragma warning disable S107 // Test helper constructs a full delivered stream message envelope.
    internal ValueTask EnqueueForTestingAsync(
        ulong offset,
        byte[] body,
        Dictionary<string, object>? applicationProperties = null,
        string? messageId = null,
        string? correlationId = null,
        string? subject = null,
        string? contentType = null,
        string? groupId = null,
        CancellationToken cancellationToken = default) =>
        _deliveryBuffer.Writer.WriteAsync(
            new DeliveredStreamMessage(
                offset,
                body,
                applicationProperties,
                messageId,
                correlationId,
                subject,
                contentType,
                groupId,
                1),
            cancellationToken);
#pragma warning restore S107

    private static Channel<DeliveredStreamMessage> CreateBuffer(ushort initialCredits) =>
        Channel.CreateBounded<DeliveredStreamMessage>(
            new BoundedChannelOptions(Math.Max(16, initialCredits * 2))
            {
                SingleReader = false,
                SingleWriter = false,
                FullMode = BoundedChannelFullMode.Wait,
            });

    private static string? GetHeaderValue(
        Dictionary<string, string> headers,
        string key) =>
        headers.TryGetValue(key, out var value) && !string.IsNullOrWhiteSpace(value)
            ? value.Trim()
            : null;

    private static async Task CloseSafelyAsync(
        Func<Task>? closeAction,
        string label)
    {
        if (closeAction is null)
        {
            return;
        }

        try
        {
            await closeAction().ConfigureAwait(false);
        }
        catch (Exception ex) when (RabbitMqStreamsHelper.IsTransientException(ex)
                                   || ex is ObjectDisposedException)
        {
            Trace.WriteLine($"Ignored RabbitMQ Streams {label} close error during disposal: {ex.Message}");
        }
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

    private async Task EnsureInitializedAsync(CancellationToken cancellationToken)
    {
        if (_initialized)
        {
            return;
        }

        await _initGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_initialized)
            {
                return;
            }

            await InitializeStreamConsumerAsync().ConfigureAwait(false);
        }
        catch (Exception ex) when (RabbitMqStreamsHelper.IsTransientException(ex))
        {
            throw new TransientBrokerException(
                SourceName,
                $"RabbitMQ Streams transient error while initializing consumer for stream '{_stream}': {ex.Message}",
                ex);
        }
        finally
        {
            _initGate.Release();
        }
    }

    private async Task InitializeStreamConsumerAsync()
    {
        var opts = _options!;
        var systemConfig = RabbitMqStreamsHelper.BuildSystemConfig(
            opts.HostName,
            opts.Port,
            opts.VirtualHost,
            opts.UserName,
            opts.Password,
            opts.UseTls,
            opts.ResolveToConfiguredEndpoint,
            opts.ClientProvidedName);

        var system = await StreamSystem.Create(systemConfig).ConfigureAwait(false);
        _streamSystem = system;

        if (opts.CreateStreamIfMissing
            && !await system.StreamExists(_stream).ConfigureAwait(false))
        {
            await system.CreateStream(new StreamSpec(_stream)).ConfigureAwait(false);
        }

        var storedOffset = await system.TryQueryOffset(_consumerName, _stream).ConfigureAwait(false);
        IOffsetType fallbackOffset = opts.StartFromFirst ? default(OffsetTypeFirst) : default(OffsetTypeNext);
        var offsetSpec = storedOffset.HasValue
            ? new OffsetTypeOffset(storedOffset.Value + 1)
            : fallbackOffset;

        if (_deadLetterStream is not null)
        {
            if (opts.CreateStreamIfMissing
                && !await system.StreamExists(_deadLetterStream).ConfigureAwait(false))
            {
                await system.CreateStream(new StreamSpec(_deadLetterStream)).ConfigureAwait(false);
            }

            _deadLetterProducer = await Producer
                .Create(
                    new ProducerConfig(system, _deadLetterStream)
                    {
                        ClientProvidedName = $"{_consumerName}-dlq",
                    })
                .ConfigureAwait(false);
        }

        var consumerConfig = new ConsumerConfig(system, _stream)
        {
            Reference = _consumerName,
            OffsetSpec = offsetSpec,
            InitialCredits = opts.InitialCredits > 0 ? opts.InitialCredits : (ushort)16,
            MessageHandler = OnStreamMessageAsync,
        };
        _consumer = await Consumer.Create(consumerConfig).ConfigureAwait(false);
        _initialized = true;
    }

    private async Task OnStreamMessageAsync(
        string stream,
        RawConsumer consumer,
        MessageContext messageContext,
        Message message)
    {
        var body = message.Data.Contents.ToArray();
        Dictionary<string, object>? appProps = null;
        if (message.ApplicationProperties is { Count: > 0 } existing)
        {
            appProps = new Dictionary<string, object>(existing, StringComparer.OrdinalIgnoreCase);
        }

        var delivered = new DeliveredStreamMessage(
            messageContext.Offset,
            body,
            appProps,
            message.Properties?.MessageId?.ToString(),
            message.Properties?.CorrelationId?.ToString(),
            message.Properties?.Subject,
            message.Properties?.ContentType,
            message.Properties?.GroupId,
            1);

        try
        {
            await _deliveryBuffer.Writer.WriteAsync(delivered, CancellationToken.None).ConfigureAwait(false);
        }
        catch (ChannelClosedException ex)
        {
            Trace.WriteLine($"Ignored late RabbitMQ Streams message after channel close: {ex.Message}");
        }
    }

    private RabbitMqStreamsMessageLease CreateLease(DeliveredStreamMessage delivered)
    {
        var headers = RabbitMqStreamsHelper.ExtractHeaders(delivered.ApplicationProperties);
        var traceParent = GetHeaderValue(headers, MessagingHeaderNames.TraceParent);
        var traceState = GetHeaderValue(headers, MessagingHeaderNames.TraceState);
        var messageId = !string.IsNullOrWhiteSpace(delivered.MessageId)
            ? delivered.MessageId
            : GetHeaderValue(headers, MessagingHeaderNames.MessageId);
        var correlationId = !string.IsNullOrWhiteSpace(delivered.CorrelationId)
            ? delivered.CorrelationId
            : GetHeaderValue(headers, MessagingHeaderNames.CorrelationId);
        var subject = !string.IsNullOrWhiteSpace(delivered.Subject)
            ? delivered.Subject
            : GetHeaderValue(headers, MessagingHeaderNames.Subject);
        var contentType = !string.IsNullOrWhiteSpace(delivered.ContentType)
            ? delivered.ContentType
            : GetHeaderValue(headers, MessagingHeaderNames.ContentType);
        var partitionKey = !string.IsNullOrWhiteSpace(delivered.GroupId)
            ? delivered.GroupId
            : null;
        var deliveryId = !string.IsNullOrWhiteSpace(messageId)
            ? messageId
            : $"{_stream}@{delivered.Offset.ToString(CultureInfo.InvariantCulture)}";

        return new RabbitMqStreamsMessageLease(
            deliveryId,
            delivered.DeliveryCount,
            delivered.Body,
            messageId,
            correlationId,
            subject,
            contentType,
            partitionKey,
            headers,
            traceParent,
            traceState,
            ct => StoreOffsetAsync(delivered.Offset, ct),
            () => RequeueLocally(delivered),
            (
                reason,
                description,
                ct) => DeadLetterDeliveryAsync(delivered, reason, description, ct));
    }

    private void RequeueLocally(DeliveredStreamMessage delivered)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        _retryQueue.Enqueue(
            delivered with
            {
                DeliveryCount = delivered.DeliveryCount + 1,
            });
    }

    private async Task StoreOffsetAsync(
        ulong offset,
        CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        cancellationToken.ThrowIfCancellationRequested();

        if (_storeOffsetOverride is not null)
        {
            await _storeOffsetOverride(offset, cancellationToken).ConfigureAwait(false);
            return;
        }

        var system = _streamSystem
                     ?? throw new TransientBrokerException(
                         SourceName,
                         "RabbitMQ Streams system is not initialized.");

        try
        {
            await system.StoreOffset(_consumerName, _stream, offset).ConfigureAwait(false);
        }
        catch (Exception ex) when (RabbitMqStreamsHelper.IsTransientException(ex))
        {
            throw new TransientBrokerException(
                SourceName,
                $"RabbitMQ Streams transient error while storing offset {offset}: {ex.Message}",
                ex);
        }
    }

    private async Task DeadLetterDeliveryAsync(
        DeliveredStreamMessage delivered,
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
                    delivered.ApplicationProperties,
                    reason,
                    description,
                    cancellationToken)
                .ConfigureAwait(false);
        }
        else if (_deadLetterProducer is not null)
        {
            var appProps = new ApplicationProperties();
            if (delivered.ApplicationProperties is not null)
            {
                foreach (var pair in delivered.ApplicationProperties)
                {
                    appProps[pair.Key] = pair.Value;
                }
            }

            appProps[MessagingHeaderNames.DeadLetterReason] = reason;
            if (!string.IsNullOrWhiteSpace(description))
            {
                appProps[MessagingHeaderNames.DeadLetterDescription] = description;
            }

            var dlqMessage = new Message(delivered.Body)
            {
                Properties = new Properties
                {
                    ContentType = string.IsNullOrWhiteSpace(delivered.ContentType)
                        ? "application/json"
                        : delivered.ContentType,
                    MessageId = delivered.MessageId,
                    CorrelationId = delivered.CorrelationId,
                    Subject = delivered.Subject,
                    GroupId = delivered.GroupId,
                },
                ApplicationProperties = appProps,
            };

            try
            {
                await _deadLetterProducer.Send(dlqMessage).ConfigureAwait(false);
            }
            catch (Exception ex) when (RabbitMqStreamsHelper.IsTransientException(ex))
            {
                throw new TransientBrokerException(
                    SourceName,
                    $"RabbitMQ Streams transient error while dead-lettering offset {delivered.Offset}: {ex.Message}",
                    ex);
            }
        }

        await StoreOffsetAsync(delivered.Offset, cancellationToken).ConfigureAwait(false);
    }

    private sealed record DeliveredStreamMessage(
        ulong Offset,
        byte[] Body,
        Dictionary<string, object>? ApplicationProperties,
        string? MessageId,
        string? CorrelationId,
        string? Subject,
        string? ContentType,
        string? GroupId,
        int DeliveryCount);

#pragma warning disable S107 // Internal message lease captures broker envelope metadata and callbacks.
    private sealed class RabbitMqStreamsMessageLease(
        string deliveryId,
        int deliveryCount,
        byte[] body,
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
        private readonly byte[] _body = body;
        private readonly Func<CancellationToken, Task> _completeAsync = completeAsync;
        private readonly Action _abandonAction = abandonAction;
        private readonly Func<string, string?, CancellationToken, Task> _deadLetterAsync = deadLetterAsync;

        public string DeliveryId { get; } = deliveryId;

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
