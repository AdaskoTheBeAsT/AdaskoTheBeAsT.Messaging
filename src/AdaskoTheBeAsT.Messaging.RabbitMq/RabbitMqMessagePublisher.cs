using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using RabbitMQ.Client;

namespace AdaskoTheBeAsT.Messaging.RabbitMq;

public sealed class RabbitMqMessagePublisher
    : IMessagePublisher,
        IAsyncDisposable
{
    private readonly ConnectionFactory? _connectionFactory;
    private readonly IChannel? _injectedChannel;
    private readonly string _exchange;
    private readonly string _routingKey;
    private readonly bool _declareExchange;
    private readonly string _exchangeType;
    private readonly bool _durableExchange;
    private readonly bool _persistentMessages;
    private readonly bool _enablePublisherConfirms;
    private readonly SemaphoreSlim _publishGate = new(1, 1);

    private IConnection? _ownedConnection;
    private IChannel? _ownedChannel;
    private int _disposed;

    public RabbitMqMessagePublisher(RabbitMqPublisherOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (string.IsNullOrWhiteSpace(options.PublisherName))
        {
            throw new ArgumentException("RabbitMqPublisherOptions.PublisherName is required.", nameof(options));
        }

        if (string.IsNullOrWhiteSpace(options.ConnectionString)
            && string.IsNullOrWhiteSpace(options.HostName))
        {
            throw new ArgumentException(
                "Either RabbitMqPublisherOptions.ConnectionString or HostName is required.",
                nameof(options));
        }

        if (string.IsNullOrWhiteSpace(options.Exchange)
            && string.IsNullOrWhiteSpace(options.RoutingKey))
        {
            throw new ArgumentException(
                "Either RabbitMqPublisherOptions.Exchange or RoutingKey is required.",
                nameof(options));
        }

        PublisherName = options.PublisherName.Trim();
        _exchange = options.Exchange?.Trim() ?? string.Empty;
        _routingKey = options.RoutingKey?.Trim() ?? string.Empty;
        _declareExchange = options.DeclareExchange;
        _exchangeType = string.IsNullOrWhiteSpace(options.ExchangeType) ? "topic" : options.ExchangeType.Trim();
        _durableExchange = options.DurableExchange;
        _persistentMessages = options.PersistentMessages;
        _enablePublisherConfirms = options.EnablePublisherConfirms;
        _connectionFactory = RabbitMqConnectionHelper.CreateFactory(
            options.ConnectionString,
            options.HostName,
            options.Port,
            options.VirtualHost,
            options.UserName,
            options.Password,
            options.UseTls,
            options.ClientProvidedName);
    }

    public RabbitMqMessagePublisher(
        string publisherName,
        string exchange,
        string routingKey,
        IChannel channel,
        bool persistentMessages = true)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(publisherName);
        ArgumentNullException.ThrowIfNull(channel);
        if (string.IsNullOrWhiteSpace(exchange)
            && string.IsNullOrWhiteSpace(routingKey))
        {
            throw new ArgumentException("Either exchange or routingKey is required.", nameof(routingKey));
        }

        PublisherName = publisherName.Trim();
        _exchange = exchange?.Trim() ?? string.Empty;
        _routingKey = routingKey?.Trim() ?? string.Empty;
        _exchangeType = "topic";
        _injectedChannel = channel;
        _persistentMessages = persistentMessages;
    }

    public string PublisherName { get; }

    private IChannel? ActiveChannel => _injectedChannel ?? _ownedChannel;

    public async Task PublishAsync(
        OutboundMessage message,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(message);

        var properties = BuildProperties(message);
        var routingKey = ResolveRoutingKey(message);

        await _publishGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await EnsureChannelAsync(cancellationToken).ConfigureAwait(false);
            await ActiveChannel!
                .BasicPublishAsync(
                    exchange: _exchange,
                    routingKey: routingKey,
                    mandatory: false,
                    basicProperties: properties,
                    body: message.Body,
                    cancellationToken: cancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception ex) when (RabbitMqConnectionHelper.IsTransientException(ex))
        {
            if (_injectedChannel is null)
            {
                await ResetOwnedResourcesAsync().ConfigureAwait(false);
            }

            throw new TransientBrokerException(
                PublisherName,
                $"RabbitMQ transient error while publishing message '{message.MessageId ?? "(none)"}': {ex.Message}",
                ex);
        }
        finally
        {
            _publishGate.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        await _publishGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        try
        {
            await ResetOwnedResourcesAsync().ConfigureAwait(false);
        }
        finally
        {
            _publishGate.Release();
        }

        _publishGate.Dispose();
    }

    private string ResolveRoutingKey(OutboundMessage message)
    {
        if (!string.IsNullOrWhiteSpace(_routingKey))
        {
            return _routingKey;
        }

        if (!string.IsNullOrWhiteSpace(message.PartitionKey))
        {
            return message.PartitionKey.Trim();
        }

        return message.Subject?.Trim() ?? string.Empty;
    }

    private BasicProperties BuildProperties(OutboundMessage message)
    {
        var headers = new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase);

        if (message.Headers is not null)
        {
            foreach (var pair in message.Headers.Where(static kv =>
                         !string.IsNullOrWhiteSpace(kv.Key) && kv.Value is not null))
            {
                headers[pair.Key.Trim()] = pair.Value;
            }
        }

        if (!string.IsNullOrWhiteSpace(message.TraceParent))
        {
            headers[MessagingHeaderNames.TraceParent] = message.TraceParent.Trim();
        }

        if (!string.IsNullOrWhiteSpace(message.TraceState))
        {
            headers[MessagingHeaderNames.TraceState] = message.TraceState.Trim();
        }

        return new BasicProperties
        {
            ContentType = string.IsNullOrWhiteSpace(message.ContentType) ? "application/json" : message.ContentType,
            DeliveryMode = _persistentMessages ? DeliveryModes.Persistent : DeliveryModes.Transient,
            MessageId = string.IsNullOrWhiteSpace(message.MessageId) ? null : message.MessageId.Trim(),
            CorrelationId = string.IsNullOrWhiteSpace(message.CorrelationId) ? null : message.CorrelationId.Trim(),
            Type = string.IsNullOrWhiteSpace(message.Subject) ? null : message.Subject.Trim(),
            Headers = headers,
        };
    }

    private async Task EnsureChannelAsync(CancellationToken cancellationToken)
    {
        if (_injectedChannel is not null
            || _ownedChannel is { IsOpen: true })
        {
            return;
        }

        if (_ownedChannel is not null)
        {
            await _ownedChannel.DisposeAsync().ConfigureAwait(false);
            _ownedChannel = null;
        }

        if (_ownedConnection is not null)
        {
            await _ownedConnection.DisposeAsync().ConfigureAwait(false);
            _ownedConnection = null;
        }

        _ownedConnection = await _connectionFactory!
            .CreateConnectionAsync(cancellationToken)
            .ConfigureAwait(false);

        var channelOptions = new CreateChannelOptions(
            publisherConfirmationsEnabled: _enablePublisherConfirms,
            publisherConfirmationTrackingEnabled: _enablePublisherConfirms);
        _ownedChannel = await _ownedConnection
            .CreateChannelAsync(channelOptions, cancellationToken)
            .ConfigureAwait(false);

        if (_declareExchange && !string.IsNullOrWhiteSpace(_exchange))
        {
            await _ownedChannel
                .ExchangeDeclareAsync(
                    exchange: _exchange,
                    type: _exchangeType,
                    durable: _durableExchange,
                    autoDelete: false,
                    arguments: null,
                    cancellationToken: cancellationToken)
                .ConfigureAwait(false);
        }
    }

    private async Task ResetOwnedResourcesAsync()
    {
        if (_ownedChannel is not null)
        {
            await _ownedChannel.DisposeAsync().ConfigureAwait(false);
            _ownedChannel = null;
        }

        if (_ownedConnection is not null)
        {
            await _ownedConnection.DisposeAsync().ConfigureAwait(false);
            _ownedConnection = null;
        }
    }
}
