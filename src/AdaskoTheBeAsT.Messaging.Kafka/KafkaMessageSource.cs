using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Confluent.Kafka;

namespace AdaskoTheBeAsT.Messaging.Kafka;

public sealed class KafkaMessageSource
    : IMessageSource,
        IDisposable
{
    private readonly IConsumer<string, byte[]> _consumer;
    private readonly IConsumer<string, byte[]>? _ownedConsumer;
    private readonly IProducer<string, byte[]>? _deadLetterProducer;
    private readonly IProducer<string, byte[]>? _ownedDeadLetterProducer;
    private readonly string? _deadLetterTopic;
    private readonly SemaphoreSlim _consumerGate = new(1, 1);
    private readonly ConcurrentDictionary<TopicPartitionOffsetKey, int> _deliveryAttempts = new();
    private int _disposed;

    public KafkaMessageSource(KafkaSourceOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (string.IsNullOrWhiteSpace(options.SourceName))
        {
            throw new ArgumentException("KafkaSourceOptions.SourceName is required.", nameof(options));
        }

        if (string.IsNullOrWhiteSpace(options.BootstrapServers))
        {
            throw new ArgumentException("KafkaSourceOptions.BootstrapServers is required.", nameof(options));
        }

        if (string.IsNullOrWhiteSpace(options.Topic))
        {
            throw new ArgumentException("KafkaSourceOptions.Topic is required.", nameof(options));
        }

        if (string.IsNullOrWhiteSpace(options.GroupId))
        {
            throw new ArgumentException("KafkaSourceOptions.GroupId is required.", nameof(options));
        }

        SourceName = options.SourceName.Trim();

        var consumerConfig = KafkaConfigHelper.BuildConsumerConfig(options);
        _ownedConsumer = new ConsumerBuilder<string, byte[]>(consumerConfig).Build();
        _ownedConsumer.Subscribe(options.Topic.Trim());
        _consumer = _ownedConsumer;

        if (!string.IsNullOrWhiteSpace(options.DeadLetterTopic))
        {
            _deadLetterTopic = options.DeadLetterTopic.Trim();
            var producerConfig = KafkaConfigHelper.BuildDeadLetterProducerConfig(options);
            _ownedDeadLetterProducer = new ProducerBuilder<string, byte[]>(producerConfig).Build();
            _deadLetterProducer = _ownedDeadLetterProducer;
        }
    }

    public KafkaMessageSource(
        string sourceName,
        IConsumer<string, byte[]> consumer,
        string? deadLetterTopic = null,
        IProducer<string, byte[]>? deadLetterProducer = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sourceName);
        ArgumentNullException.ThrowIfNull(consumer);

        SourceName = sourceName.Trim();
        _consumer = consumer;
        _deadLetterTopic = string.IsNullOrWhiteSpace(deadLetterTopic) ? null : deadLetterTopic.Trim();
        _deadLetterProducer = deadLetterProducer;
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

        var wait = maxWaitTime > TimeSpan.Zero ? maxWaitTime : TimeSpan.FromMilliseconds(100);
        await _consumerGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            return await Task
                .Run(() => ConsumeBatch(maxMessages, wait, cancellationToken), cancellationToken)
                .ConfigureAwait(false);
        }
        catch (ConsumeException ex) when (KafkaConfigHelper.IsTransientError(ex.Error))
        {
            throw new TransientBrokerException(
                SourceName,
                $"Kafka transient consume error: {ex.Error.Reason}",
                ex);
        }
        catch (KafkaException ex) when (KafkaConfigHelper.IsTransientError(ex.Error))
        {
            throw new TransientBrokerException(
                SourceName,
                $"Kafka transient broker error: {ex.Error.Reason}",
                ex);
        }
        finally
        {
            _consumerGate.Release();
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        try
        {
            _ownedConsumer?.Close();
        }
        catch (KafkaException ex)
        {
            Trace.WriteLine($"Ignored Kafka consumer close error during disposal: {ex.Message}");
        }
        catch (ObjectDisposedException ex)
        {
            Trace.WriteLine($"Ignored Kafka consumer disposed error during disposal: {ex.Message}");
        }

        _ownedConsumer?.Dispose();
        _ownedDeadLetterProducer?.Dispose();
        _consumerGate.Dispose();
    }

    private static string? GetHeaderValue(
        Dictionary<string, string> headers,
        string key) =>
        headers.TryGetValue(key, out var value) && !string.IsNullOrWhiteSpace(value)
            ? value.Trim()
            : null;

    private static TimeSpan ComputeConsumeSlice(
        int leaseCount,
        TimeSpan remaining,
        TimeSpan maxSlice)
    {
        var cap = leaseCount == 0 ? maxSlice : TimeSpan.FromMilliseconds(10);
        return remaining < cap ? remaining : cap;
    }

    private List<IMessageLease> ConsumeBatch(
        int maxMessages,
        TimeSpan maxWaitTime,
        CancellationToken cancellationToken)
    {
        var leases = new List<IMessageLease>(Math.Min(maxMessages, 32));
        var startTimestamp = Stopwatch.GetTimestamp();
        var maxSlice = TimeSpan.FromMilliseconds(200);

        while (leases.Count < maxMessages)
        {
            cancellationToken.ThrowIfCancellationRequested();

            var elapsed = Stopwatch.GetElapsedTime(startTimestamp);
            var remaining = maxWaitTime - elapsed;
            if (remaining <= TimeSpan.Zero)
            {
                break;
            }

            var slice = ComputeConsumeSlice(leases.Count, remaining, maxSlice);
            var callStart = Stopwatch.GetTimestamp();
            var consumeResult = _consumer.Consume(slice);
            if (consumeResult is null)
            {
                if (leases.Count > 0
                    || Stopwatch.GetElapsedTime(callStart) < TimeSpan.FromMilliseconds(5))
                {
                    break;
                }

                continue;
            }

            if (consumeResult.IsPartitionEOF
                || consumeResult.Message is null)
            {
                continue;
            }

            leases.Add(CreateLease(consumeResult));
        }

        return leases;
    }

    private KafkaMessageLease CreateLease(ConsumeResult<string, byte[]> consumeResult)
    {
        var key = new TopicPartitionOffsetKey(
            consumeResult.Topic,
            consumeResult.Partition.Value,
            consumeResult.Offset.Value);
        var deliveryCount = _deliveryAttempts.AddOrUpdate(
            key,
            1,
            static (
                _,
                current) => current + 1);

        var body = consumeResult.Message.Value ?? [];
        var headers = KafkaConfigHelper.ExtractHeaders(consumeResult.Message.Headers);
        var messageId = GetHeaderValue(headers, MessagingHeaderNames.MessageId);
        var correlationId = GetHeaderValue(headers, MessagingHeaderNames.CorrelationId);
        var subject = GetHeaderValue(headers, MessagingHeaderNames.Subject);
        var contentType = GetHeaderValue(headers, MessagingHeaderNames.ContentType);
        var partitionKey = !string.IsNullOrWhiteSpace(consumeResult.Message.Key)
            ? consumeResult.Message.Key
            : null;
        var traceParent = GetHeaderValue(headers, MessagingHeaderNames.TraceParent);
        var traceState = GetHeaderValue(headers, MessagingHeaderNames.TraceState);
        var deliveryId = string.Create(
            CultureInfo.InvariantCulture,
            $"{consumeResult.Topic}[{consumeResult.Partition.Value}]@{consumeResult.Offset.Value}");

        return new KafkaMessageLease(
            deliveryId,
            deliveryCount,
            body,
            messageId,
            correlationId,
            subject,
            contentType,
            partitionKey,
            headers,
            traceParent,
            traceState,
            ct => CommitOffsetAsync(consumeResult, key, ct),
            ct => SeekOffsetAsync(consumeResult, ct),
            (
                reason,
                description,
                ct) => DeadLetterMessageAsync(consumeResult, key, reason, description, ct));
    }

    private async Task CommitOffsetAsync(
        ConsumeResult<string, byte[]> consumeResult,
        TopicPartitionOffsetKey key,
        CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        await _consumerGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            _consumer.Commit(consumeResult);
            _deliveryAttempts.TryRemove(key, out _);
        }
        catch (KafkaException ex) when (KafkaConfigHelper.IsTransientError(ex.Error))
        {
            throw new TransientBrokerException(
                SourceName,
                $"Kafka transient error while committing offset {consumeResult.TopicPartitionOffset}: {ex.Error.Reason}",
                ex);
        }
        finally
        {
            _consumerGate.Release();
        }
    }

    private async Task SeekOffsetAsync(
        ConsumeResult<string, byte[]> consumeResult,
        CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        await _consumerGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            _consumer.Seek(consumeResult.TopicPartitionOffset);
        }
        catch (KafkaException ex) when (KafkaConfigHelper.IsTransientError(ex.Error))
        {
            throw new TransientBrokerException(
                SourceName,
                $"Kafka transient error while seeking offset {consumeResult.TopicPartitionOffset}: {ex.Error.Reason}",
                ex);
        }
        finally
        {
            _consumerGate.Release();
        }
    }

    private async Task DeadLetterMessageAsync(
        ConsumeResult<string, byte[]> consumeResult,
        TopicPartitionOffsetKey key,
        string reason,
        string? description,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(reason);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        if (_deadLetterProducer is not null
            && !string.IsNullOrWhiteSpace(_deadLetterTopic))
        {
            await ProduceDeadLetterAsync(consumeResult, reason, description, cancellationToken).ConfigureAwait(false);
        }

        await CommitOffsetAsync(consumeResult, key, cancellationToken).ConfigureAwait(false);
    }

    private async Task ProduceDeadLetterAsync(
        ConsumeResult<string, byte[]> consumeResult,
        string reason,
        string? description,
        CancellationToken cancellationToken)
    {
        var dlqHeaders = new Headers();
        if (consumeResult.Message.Headers is not null)
        {
            foreach (var existing in consumeResult.Message.Headers)
            {
                dlqHeaders.Add(existing.Key, existing.GetValueBytes());
            }
        }

        KafkaConfigHelper.AddHeader(dlqHeaders, MessagingHeaderNames.DeadLetterReason, reason);
        if (!string.IsNullOrWhiteSpace(description))
        {
            KafkaConfigHelper.AddHeader(dlqHeaders, MessagingHeaderNames.DeadLetterDescription, description);
        }

        var dlqMessage = new Message<string, byte[]>
        {
            Key = consumeResult.Message.Key,
            Value = consumeResult.Message.Value ?? [],
            Headers = dlqHeaders,
        };

        try
        {
            await _deadLetterProducer!
                .ProduceAsync(_deadLetterTopic!, dlqMessage, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (ProduceException<string, byte[]> ex) when (KafkaConfigHelper.IsTransientError(ex.Error))
        {
            throw new TransientBrokerException(
                SourceName,
                $"Kafka transient error while producing dead-letter message to '{_deadLetterTopic}': {ex.Error.Reason}",
                ex);
        }
        catch (KafkaException ex) when (KafkaConfigHelper.IsTransientError(ex.Error))
        {
            throw new TransientBrokerException(
                SourceName,
                $"Kafka transient error while producing dead-letter message to '{_deadLetterTopic}': {ex.Error.Reason}",
                ex);
        }
    }

    private readonly record struct TopicPartitionOffsetKey(
        string Topic,
        int Partition,
        long Offset);

#pragma warning disable S107 // Internal message lease captures broker envelope metadata and callbacks.
    private sealed class KafkaMessageLease(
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
        Func<CancellationToken, Task> abandonAsync,
        Func<string, string?, CancellationToken, Task> deadLetterAsync)
        : IMessageLease
    {
        private readonly byte[] _body = body;
        private readonly Func<CancellationToken, Task> _completeAsync = completeAsync;
        private readonly Func<CancellationToken, Task> _abandonAsync = abandonAsync;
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
            CancellationToken cancellationToken = default) =>
            _abandonAsync(cancellationToken);

        public Task DeadLetterAsync(
            string reason,
            string? description = null,
            CancellationToken cancellationToken = default) =>
            _deadLetterAsync(reason, description, cancellationToken);

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
#pragma warning restore S107
}
