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

    private DelegateMessageLease CreateLease(ConsumeResult<string, byte[]> consumeResult)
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
        var deliveryId = string.Create(
            CultureInfo.InvariantCulture,
            $"{consumeResult.Topic}[{consumeResult.Partition.Value}]@{consumeResult.Offset.Value}");
        var metadata = new MessageLeaseMetadata
        {
            DeliveryId = deliveryId,
            DeliveryCount = deliveryCount,
            Body = body,
            MessageId = MessagingMetadataHelper.GetHeaderValue(headers, MessagingHeaderNames.MessageId),
            CorrelationId = MessagingMetadataHelper.GetHeaderValue(headers, MessagingHeaderNames.CorrelationId),
            Subject = MessagingMetadataHelper.GetHeaderValue(headers, MessagingHeaderNames.Subject),
            ContentType = MessagingMetadataHelper.GetHeaderValue(headers, MessagingHeaderNames.ContentType),
            PartitionKey = !string.IsNullOrWhiteSpace(consumeResult.Message.Key)
                ? consumeResult.Message.Key
                : null,
            Headers = headers,
            TraceParent = MessagingMetadataHelper.GetHeaderValue(headers, MessagingHeaderNames.TraceParent),
            TraceState = MessagingMetadataHelper.GetHeaderValue(headers, MessagingHeaderNames.TraceState),
        };

        return new DelegateMessageLease(
            metadata,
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
}
