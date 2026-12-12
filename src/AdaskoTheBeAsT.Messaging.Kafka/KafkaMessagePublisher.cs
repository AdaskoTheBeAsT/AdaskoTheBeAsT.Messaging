using System;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Confluent.Kafka;

namespace AdaskoTheBeAsT.Messaging.Kafka;

public sealed class KafkaMessagePublisher
    : IMessagePublisher,
        IDisposable
{
    private readonly IProducer<string, byte[]> _producer;
    private readonly IProducer<string, byte[]>? _ownedProducer;
    private readonly string _topic;
    private int _disposed;

    public KafkaMessagePublisher(KafkaPublisherOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (string.IsNullOrWhiteSpace(options.PublisherName))
        {
            throw new ArgumentException("KafkaPublisherOptions.PublisherName is required.", nameof(options));
        }

        if (string.IsNullOrWhiteSpace(options.BootstrapServers))
        {
            throw new ArgumentException("KafkaPublisherOptions.BootstrapServers is required.", nameof(options));
        }

        if (string.IsNullOrWhiteSpace(options.Topic))
        {
            throw new ArgumentException("KafkaPublisherOptions.Topic is required.", nameof(options));
        }

        PublisherName = options.PublisherName.Trim();
        _topic = options.Topic.Trim();

        var config = KafkaConfigHelper.BuildProducerConfig(options);
        _ownedProducer = new ProducerBuilder<string, byte[]>(config).Build();
        _producer = _ownedProducer;
    }

    public KafkaMessagePublisher(
        string publisherName,
        string topic,
        IProducer<string, byte[]> producer)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(publisherName);
        ArgumentException.ThrowIfNullOrWhiteSpace(topic);
        ArgumentNullException.ThrowIfNull(producer);

        PublisherName = publisherName.Trim();
        _topic = topic.Trim();
        _producer = producer;
    }

    public string PublisherName { get; }

    public async Task PublishAsync(
        OutboundMessage message,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(message);

        var key = ResolveMessageKey(message);

        var kafkaMessage = new Message<string, byte[]>
        {
            Key = key,
            Value = message.Body.ToArray(),
            Headers = BuildHeaders(message),
        };

        try
        {
            await _producer.ProduceAsync(_topic, kafkaMessage, cancellationToken).ConfigureAwait(false);
        }
        catch (ProduceException<string, byte[]> ex) when (KafkaConfigHelper.IsTransientError(ex.Error))
        {
            throw new TransientBrokerException(
                PublisherName,
                $"Kafka transient error while publishing message '{message.MessageId ?? "(none)"}': {ex.Error.Reason}",
                ex);
        }
        catch (KafkaException ex) when (KafkaConfigHelper.IsTransientError(ex.Error))
        {
            throw new TransientBrokerException(
                PublisherName,
                $"Kafka transient error while publishing message '{message.MessageId ?? "(none)"}': {ex.Error.Reason}",
                ex);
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
            _ownedProducer?.Flush(TimeSpan.FromSeconds(5));
        }
        catch (KafkaException ex)
        {
            Trace.WriteLine($"Ignored Kafka producer flush error during disposal: {ex.Message}");
        }
        catch (ObjectDisposedException ex)
        {
            Trace.WriteLine($"Ignored Kafka producer disposed error during disposal: {ex.Message}");
        }

        _ownedProducer?.Dispose();
    }

    private static string ResolveMessageKey(OutboundMessage message)
    {
        if (!string.IsNullOrWhiteSpace(message.PartitionKey))
        {
            return message.PartitionKey.Trim();
        }

        if (!string.IsNullOrWhiteSpace(message.CorrelationId))
        {
            return message.CorrelationId.Trim();
        }

        return message.MessageId?.Trim() ?? string.Empty;
    }

    private static Headers BuildHeaders(OutboundMessage message)
    {
        var headers = new Headers();

        if (message.Headers is not null)
        {
            foreach (var pair in message.Headers.Where(static kv =>
                         !string.IsNullOrWhiteSpace(kv.Key) && kv.Value is not null))
            {
                KafkaConfigHelper.AddHeader(headers, pair.Key.Trim(), pair.Value);
            }
        }

        if (!string.IsNullOrWhiteSpace(message.MessageId))
        {
            KafkaConfigHelper.AddHeader(headers, MessagingHeaderNames.MessageId, message.MessageId.Trim());
        }

        if (!string.IsNullOrWhiteSpace(message.CorrelationId))
        {
            KafkaConfigHelper.AddHeader(headers, MessagingHeaderNames.CorrelationId, message.CorrelationId.Trim());
        }

        if (!string.IsNullOrWhiteSpace(message.Subject))
        {
            KafkaConfigHelper.AddHeader(headers, MessagingHeaderNames.Subject, message.Subject.Trim());
        }

        if (!string.IsNullOrWhiteSpace(message.ContentType))
        {
            KafkaConfigHelper.AddHeader(headers, MessagingHeaderNames.ContentType, message.ContentType.Trim());
        }

        if (!string.IsNullOrWhiteSpace(message.TraceParent))
        {
            KafkaConfigHelper.AddHeader(headers, MessagingHeaderNames.TraceParent, message.TraceParent.Trim());
        }

        if (!string.IsNullOrWhiteSpace(message.TraceState))
        {
            KafkaConfigHelper.AddHeader(headers, MessagingHeaderNames.TraceState, message.TraceState.Trim());
        }

        return headers;
    }
}
