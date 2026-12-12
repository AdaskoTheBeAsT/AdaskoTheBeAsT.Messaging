using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Azure.Messaging.EventHubs;
using Azure.Messaging.EventHubs.Producer;

namespace AdaskoTheBeAsT.Messaging.AzureEventHubs;

public sealed class AzureEventHubsMessagePublisher
    : IMessagePublisher,
        IAsyncDisposable
{
    private readonly EventHubProducerClient? _ownedProducer;
    private readonly EventHubProducerClient? _injectedProducer;
    private readonly Func<EventData, SendEventOptions, CancellationToken, Task>? _sendOverride;
    private int _disposed;

    public AzureEventHubsMessagePublisher(AzureEventHubsPublisherOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (string.IsNullOrWhiteSpace(options.PublisherName))
        {
            throw new ArgumentException("AzureEventHubsPublisherOptions.PublisherName is required.", nameof(options));
        }

        if (string.IsNullOrWhiteSpace(options.ConnectionString)
            && string.IsNullOrWhiteSpace(options.FullyQualifiedNamespace))
        {
            throw new ArgumentException(
                "Either AzureEventHubsPublisherOptions.ConnectionString or FullyQualifiedNamespace is required.",
                nameof(options));
        }

        if (string.IsNullOrWhiteSpace(options.EventHubName))
        {
            throw new ArgumentException("AzureEventHubsPublisherOptions.EventHubName is required.", nameof(options));
        }

        PublisherName = options.PublisherName.Trim();
        _ownedProducer = CreateProducerClient(options);
    }

    public AzureEventHubsMessagePublisher(
        string publisherName,
        EventHubProducerClient producerClient)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(publisherName);
        ArgumentNullException.ThrowIfNull(producerClient);

        PublisherName = publisherName.Trim();
        _injectedProducer = producerClient;
    }

    internal AzureEventHubsMessagePublisher(
        string publisherName,
        Func<EventData, SendEventOptions, CancellationToken, Task> sendOverride)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(publisherName);
        ArgumentNullException.ThrowIfNull(sendOverride);

        PublisherName = publisherName.Trim();
        _sendOverride = sendOverride;
    }

    public string PublisherName { get; }

    public async Task PublishAsync(
        OutboundMessage message,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(message);

        var eventData = BuildEventData(message);
        var sendOptions = new SendEventOptions
        {
            PartitionKey = ResolvePartitionKey(message),
        };

        try
        {
            if (_sendOverride is not null)
            {
                await _sendOverride(eventData, sendOptions, cancellationToken).ConfigureAwait(false);
                return;
            }

            var producer = _injectedProducer ?? _ownedProducer!;
            await producer.SendAsync([eventData], sendOptions, cancellationToken).ConfigureAwait(false);
        }
        catch (EventHubsException ex) when (ex.IsTransient)
        {
            throw new TransientBrokerException(
                PublisherName,
                $"Azure Event Hubs transient error while publishing message '{message.MessageId ?? "(none)"}': {ex.Message}",
                ex);
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        if (_ownedProducer is not null)
        {
            await _ownedProducer.DisposeAsync().ConfigureAwait(false);
        }
    }

    private static string? ResolvePartitionKey(OutboundMessage message)
    {
        if (!string.IsNullOrWhiteSpace(message.PartitionKey))
        {
            return message.PartitionKey.Trim();
        }

        if (!string.IsNullOrWhiteSpace(message.CorrelationId))
        {
            return message.CorrelationId.Trim();
        }

        return message.MessageId?.Trim();
    }

    private static EventHubProducerClient CreateProducerClient(AzureEventHubsPublisherOptions options)
    {
        var producerOptions = new EventHubProducerClientOptions
        {
            ConnectionOptions = new EventHubConnectionOptions
            {
                TransportType = options.UseWebSockets
                    ? EventHubsTransportType.AmqpWebSockets
                    : EventHubsTransportType.AmqpTcp,
            },
        };

        if (!string.IsNullOrWhiteSpace(options.ConnectionString))
        {
            return new EventHubProducerClient(
                options.ConnectionString.Trim(),
                options.EventHubName.Trim(),
                producerOptions);
        }

        var credential = AzureEventHubsCredentialFactory.Create(options.Credential, options.ManagedIdentityClientId);
        return new EventHubProducerClient(
            options.FullyQualifiedNamespace!.Trim(),
            options.EventHubName.Trim(),
            credential,
            producerOptions);
    }

    private static EventData BuildEventData(OutboundMessage message)
    {
        var eventData = new EventData(message.Body)
        {
            ContentType = string.IsNullOrWhiteSpace(message.ContentType) ? "application/json" : message.ContentType,
            MessageId = string.IsNullOrWhiteSpace(message.MessageId) ? null : message.MessageId.Trim(),
            CorrelationId = string.IsNullOrWhiteSpace(message.CorrelationId) ? null : message.CorrelationId.Trim(),
        };

        if (message.Headers is not null)
        {
            foreach (var pair in message.Headers.Where(static kv =>
                         !string.IsNullOrWhiteSpace(kv.Key) && kv.Value is not null))
            {
                eventData.Properties[pair.Key.Trim()] = pair.Value;
            }
        }

        if (!string.IsNullOrWhiteSpace(message.Subject))
        {
            eventData.Properties[MessagingHeaderNames.Subject] = message.Subject.Trim();
        }

        if (!string.IsNullOrWhiteSpace(message.TraceParent))
        {
            eventData.Properties[MessagingHeaderNames.TraceParent] = message.TraceParent.Trim();
        }

        if (!string.IsNullOrWhiteSpace(message.TraceState))
        {
            eventData.Properties[MessagingHeaderNames.TraceState] = message.TraceState.Trim();
        }

        return eventData;
    }
}
