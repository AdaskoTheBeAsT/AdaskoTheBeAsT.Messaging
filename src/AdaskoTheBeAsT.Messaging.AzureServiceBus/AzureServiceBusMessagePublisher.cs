using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Azure.Messaging.ServiceBus;

namespace AdaskoTheBeAsT.Messaging.AzureServiceBus;

public sealed class AzureServiceBusMessagePublisher
    : IMessagePublisher,
        IAsyncDisposable
{
    private readonly ServiceBusClient? _ownedClient;
    private readonly ServiceBusSender? _ownedSender;
    private readonly ServiceBusSender _sender;
    private int _disposed;

    public AzureServiceBusMessagePublisher(AzureServiceBusPublisherOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (string.IsNullOrWhiteSpace(options.PublisherName))
        {
            throw new ArgumentException("AzureServiceBusPublisherOptions.PublisherName is required.", nameof(options));
        }

        if (string.IsNullOrWhiteSpace(options.TopicOrQueueName))
        {
            throw new ArgumentException(
                "AzureServiceBusPublisherOptions.TopicOrQueueName is required.",
                nameof(options));
        }

        PublisherName = options.PublisherName.Trim();
        _ownedClient = CreateServiceBusClient(options);
        _ownedSender = _ownedClient.CreateSender(options.TopicOrQueueName.Trim());
        _sender = _ownedSender;
    }

    public AzureServiceBusMessagePublisher(
        string publisherName,
        ServiceBusSender sender)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(publisherName);
        ArgumentNullException.ThrowIfNull(sender);

        PublisherName = publisherName.Trim();
        _sender = sender;
    }

    public string PublisherName { get; }

    public async Task PublishAsync(
        OutboundMessage message,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        var sbMessage = BuildServiceBusMessage(message);

        try
        {
            await _sender.SendMessageAsync(sbMessage, cancellationToken).ConfigureAwait(false);
        }
        catch (ServiceBusException ex) when (ex.IsTransient)
        {
            throw new TransientBrokerException(
                PublisherName,
                $"Azure Service Bus transient error while publishing message '{message.MessageId ?? "(none)"}': {ex.Message}",
                ex);
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        if (_ownedSender is not null)
        {
            await _ownedSender.DisposeAsync().ConfigureAwait(false);
        }

        if (_ownedClient is not null)
        {
            await _ownedClient.DisposeAsync().ConfigureAwait(false);
        }
    }

    private static ServiceBusMessage BuildServiceBusMessage(OutboundMessage message)
    {
        var sbMessage = new ServiceBusMessage(message.Body)
        {
            ContentType = string.IsNullOrWhiteSpace(message.ContentType) ? "application/json" : message.ContentType,
        };

        if (!string.IsNullOrWhiteSpace(message.MessageId))
        {
            sbMessage.MessageId = message.MessageId.Trim();
        }

        if (!string.IsNullOrWhiteSpace(message.CorrelationId))
        {
            sbMessage.CorrelationId = message.CorrelationId.Trim();
        }

        if (!string.IsNullOrWhiteSpace(message.Subject))
        {
            sbMessage.Subject = message.Subject.Trim();
        }

        if (!string.IsNullOrWhiteSpace(message.PartitionKey))
        {
            sbMessage.PartitionKey = message.PartitionKey.Trim();
        }

        if (message.Headers is not null)
        {
            foreach (var pair in message.Headers.Where(static kv =>
                         !string.IsNullOrWhiteSpace(kv.Key) && kv.Value is not null))
            {
                sbMessage.ApplicationProperties[pair.Key.Trim()] = pair.Value;
            }
        }

        if (!string.IsNullOrWhiteSpace(message.TraceParent))
        {
            sbMessage.ApplicationProperties[MessagingHeaderNames.TraceParent] = message.TraceParent.Trim();
        }

        if (!string.IsNullOrWhiteSpace(message.TraceState))
        {
            sbMessage.ApplicationProperties[MessagingHeaderNames.TraceState] = message.TraceState.Trim();
        }

        return sbMessage;
    }

    private static ServiceBusClient CreateServiceBusClient(AzureServiceBusPublisherOptions options)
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
}
