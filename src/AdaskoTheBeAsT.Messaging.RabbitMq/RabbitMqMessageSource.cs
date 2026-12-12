using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace AdaskoTheBeAsT.Messaging.RabbitMq;

public sealed class RabbitMqMessageSource
    : IMessageSource,
        IAsyncDisposable
{
    private readonly ConnectionFactory? _connectionFactory;
    private readonly IChannel? _injectedChannel;
    private readonly string _queueName;
    private readonly bool _declareQueue;
    private readonly bool _durableQueue;
    private readonly string? _deadLetterExchange;
    private readonly string? _deadLetterRoutingKey;
    private readonly ushort _prefetchCount;
    private readonly SemaphoreSlim _initGate = new(1, 1);
    private readonly SemaphoreSlim _channelGate = new(1, 1);
    private readonly Channel<DeliveredRabbitMqMessage> _deliveryBuffer;

    private IConnection? _ownedConnection;
    private IChannel? _ownedChannel;
    private string? _consumerTag;
    private bool _initialized;
    private int _disposed;

    public RabbitMqMessageSource(RabbitMqSourceOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (string.IsNullOrWhiteSpace(options.SourceName))
        {
            throw new ArgumentException("RabbitMqSourceOptions.SourceName is required.", nameof(options));
        }

        if (string.IsNullOrWhiteSpace(options.QueueName))
        {
            throw new ArgumentException("RabbitMqSourceOptions.QueueName is required.", nameof(options));
        }

        if (string.IsNullOrWhiteSpace(options.ConnectionString)
            && string.IsNullOrWhiteSpace(options.HostName))
        {
            throw new ArgumentException(
                "Either RabbitMqSourceOptions.ConnectionString or HostName is required.",
                nameof(options));
        }

        SourceName = options.SourceName.Trim();
        _queueName = options.QueueName.Trim();
        _declareQueue = options.DeclareQueue;
        _durableQueue = options.DurableQueue;
        _deadLetterExchange = string.IsNullOrWhiteSpace(options.DeadLetterExchange)
            ? null
            : options.DeadLetterExchange.Trim();
        _deadLetterRoutingKey = string.IsNullOrWhiteSpace(options.DeadLetterRoutingKey)
            ? null
            : options.DeadLetterRoutingKey.Trim();
        _prefetchCount = options.PrefetchCount > 0 ? options.PrefetchCount : (ushort)16;
        _connectionFactory = RabbitMqConnectionHelper.CreateFactory(
            options.ConnectionString,
            options.HostName,
            options.Port,
            options.VirtualHost,
            options.UserName,
            options.Password,
            options.UseTls,
            options.ClientProvidedName);
        _deliveryBuffer = CreateBuffer(_prefetchCount);
    }

    public RabbitMqMessageSource(
        string sourceName,
        string queueName,
        IChannel channel,
        ushort prefetchCount = 16,
        string? deadLetterExchange = null,
        string? deadLetterRoutingKey = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sourceName);
        ArgumentException.ThrowIfNullOrWhiteSpace(queueName);
        ArgumentNullException.ThrowIfNull(channel);

        SourceName = sourceName.Trim();
        _queueName = queueName.Trim();
        _injectedChannel = channel;
        _prefetchCount = prefetchCount > 0 ? prefetchCount : (ushort)16;
        _deadLetterExchange = string.IsNullOrWhiteSpace(deadLetterExchange) ? null : deadLetterExchange.Trim();
        _deadLetterRoutingKey = string.IsNullOrWhiteSpace(deadLetterRoutingKey) ? null : deadLetterRoutingKey.Trim();
        _deliveryBuffer = CreateBuffer(_prefetchCount);
    }

    public string SourceName { get; }

    private IChannel? ActiveChannel => _injectedChannel ?? _ownedChannel;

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

        return await MessageChannelHelper
            .ReceiveBufferedAsync(
                _deliveryBuffer.Reader,
                maxMessages,
                maxWaitTime,
                DrainAvailable,
                cancellationToken)
            .ConfigureAwait(false);
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _deliveryBuffer.Writer.TryComplete();

        await _channelGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        try
        {
            var channel = ActiveChannel;
            if (channel is not null
                && !string.IsNullOrWhiteSpace(_consumerTag))
            {
                try
                {
                    await channel
                        .BasicCancelAsync(_consumerTag, noWait: false, CancellationToken.None)
                        .ConfigureAwait(false);
                }
                catch (Exception ex) when (RabbitMqConnectionHelper.IsTransientException(ex)
                                           || ex is ObjectDisposedException)
                {
                    Trace.WriteLine($"Ignored RabbitMQ consumer cancel error during disposal: {ex.Message}");
                }
            }

            await ResetOwnedResourcesAsync().ConfigureAwait(false);
        }
        finally
        {
            _channelGate.Release();
        }

        _initGate.Dispose();
        _channelGate.Dispose();
    }

    private static Channel<DeliveredRabbitMqMessage> CreateBuffer(ushort prefetchCount) =>
        Channel.CreateBounded<DeliveredRabbitMqMessage>(
            new BoundedChannelOptions(Math.Max(16, prefetchCount * 2))
            {
                SingleReader = false,
                SingleWriter = false,
                FullMode = BoundedChannelFullMode.Wait,
            });

    private static BasicProperties BuildDeadLetterProperties(
        DeliveredRabbitMqMessage delivered,
        string reason,
        string? description)
    {
        Dictionary<string, object?> headers = delivered.RawHeaders is not null
            ? new Dictionary<string, object?>(delivered.RawHeaders, StringComparer.OrdinalIgnoreCase)
            : [with(StringComparer.OrdinalIgnoreCase)];
        headers[MessagingHeaderNames.DeadLetterReason] = reason;
        if (!string.IsNullOrWhiteSpace(description))
        {
            headers[MessagingHeaderNames.DeadLetterDescription] = description;
        }

        return new BasicProperties
        {
            ContentType = string.IsNullOrWhiteSpace(delivered.ContentType)
                ? "application/json"
                : delivered.ContentType,
            DeliveryMode = DeliveryModes.Persistent,
            MessageId = delivered.MessageId,
            CorrelationId = delivered.CorrelationId,
            Type = delivered.Subject,
            Headers = headers,
        };
    }

    private void DrainAvailable(
        List<IMessageLease> leases,
        int maxMessages)
    {
        while (leases.Count < maxMessages
               && _deliveryBuffer.Reader.TryRead(out var item))
        {
            leases.Add(CreateLease(item));
        }
    }

    private async Task EnsureInitializedAsync(CancellationToken cancellationToken)
    {
        if (_initialized && ActiveChannel is { IsOpen: true })
        {
            return;
        }

        await _initGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_initialized && ActiveChannel is { IsOpen: true })
            {
                return;
            }

            await InitializeConsumerCoreAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (RabbitMqConnectionHelper.IsTransientException(ex))
        {
            throw new TransientBrokerException(
                SourceName,
                $"RabbitMQ transient error while initializing consumer for queue '{_queueName}': {ex.Message}",
                ex);
        }
        finally
        {
            _initGate.Release();
        }
    }

    private async Task InitializeConsumerCoreAsync(CancellationToken cancellationToken)
    {
        await EnsureOpenChannelAsync(cancellationToken).ConfigureAwait(false);
        var channel = ActiveChannel!;
        if (_declareQueue)
        {
            await channel
                .QueueDeclareAsync(
                    queue: _queueName,
                    durable: _durableQueue,
                    exclusive: false,
                    autoDelete: false,
                    arguments: null,
                    cancellationToken: cancellationToken)
                .ConfigureAwait(false);
        }

        await channel
            .BasicQosAsync(0, _prefetchCount, global: false, cancellationToken)
            .ConfigureAwait(false);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += OnMessageReceivedAsync;

        _consumerTag = await channel
            .BasicConsumeAsync(
                queue: _queueName,
                autoAck: false,
                consumer: consumer,
                cancellationToken: cancellationToken)
            .ConfigureAwait(false);

        _initialized = true;
    }

    private async Task EnsureOpenChannelAsync(CancellationToken cancellationToken)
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

        _initialized = false;
        _ownedConnection = await _connectionFactory!
            .CreateConnectionAsync(cancellationToken)
            .ConfigureAwait(false);
        _ownedChannel = await _ownedConnection
            .CreateChannelAsync(cancellationToken: cancellationToken)
            .ConfigureAwait(false);
    }

    private async Task OnMessageReceivedAsync(
        object sender,
        BasicDeliverEventArgs args)
    {
        var bodyCopy = args.Body.ToArray();
        var rawHeadersCopy = args.BasicProperties?.Headers is { Count: > 0 } headers
            ? new Dictionary<string, object?>(headers, StringComparer.OrdinalIgnoreCase)
            : null;
        var deliveryCount = RabbitMqConnectionHelper.ResolveDeliveryCount(rawHeadersCopy, args.Redelivered);

        var delivered = new DeliveredRabbitMqMessage(
            args.DeliveryTag,
            bodyCopy,
            rawHeadersCopy,
            deliveryCount,
            args.BasicProperties?.MessageId,
            args.BasicProperties?.CorrelationId,
            args.BasicProperties?.Type,
            args.BasicProperties?.ContentType,
            args.RoutingKey);

        try
        {
            await _deliveryBuffer.Writer.WriteAsync(delivered, args.CancellationToken).ConfigureAwait(false);
        }
        catch (ChannelClosedException ex)
        {
            Trace.WriteLine($"Ignored late RabbitMQ delivery after channel close: {ex.Message}");
        }
    }

    private DelegateMessageLease CreateLease(DeliveredRabbitMqMessage delivered)
    {
        var headers = RabbitMqConnectionHelper.ExtractHeaders(delivered.RawHeaders);
        var metadata = MessagingMetadataHelper.CreateLeaseMetadata(
            delivered.DeliveryTag.ToString(CultureInfo.InvariantCulture),
            delivered.DeliveryCount,
            delivered.Body,
            headers,
            new MessageEnvelopeOverrides(
                delivered.MessageId,
                delivered.CorrelationId,
                delivered.Subject,
                delivered.ContentType,
                delivered.RoutingKey));

        return new DelegateMessageLease(
            metadata,
            ct => AcknowledgeAsync(delivered.DeliveryTag, ct),
            ct => RejectAsync(delivered.DeliveryTag, requeue: true, ct),
            (
                reason,
                description,
                ct) => DeadLetterDeliveryAsync(delivered, reason, description, ct));
    }

    private async Task AcknowledgeAsync(
        ulong deliveryTag,
        CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        await _channelGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var channel = ActiveChannel
                          ?? throw new TransientBrokerException(
                              SourceName,
                              "RabbitMQ channel is not initialized.");
            await channel.BasicAckAsync(deliveryTag, multiple: false, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (RabbitMqConnectionHelper.IsTransientException(ex))
        {
            throw new TransientBrokerException(
                SourceName,
                $"RabbitMQ transient error while acknowledging delivery tag {deliveryTag}: {ex.Message}",
                ex);
        }
        finally
        {
            _channelGate.Release();
        }
    }

    private async Task RejectAsync(
        ulong deliveryTag,
        bool requeue,
        CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        await _channelGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var channel = ActiveChannel
                          ?? throw new TransientBrokerException(
                              SourceName,
                              "RabbitMQ channel is not initialized.");
            await channel
                .BasicNackAsync(deliveryTag, multiple: false, requeue: requeue, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception ex) when (RabbitMqConnectionHelper.IsTransientException(ex))
        {
            throw new TransientBrokerException(
                SourceName,
                $"RabbitMQ transient error while nacking delivery tag {deliveryTag}: {ex.Message}",
                ex);
        }
        finally
        {
            _channelGate.Release();
        }
    }

    private async Task DeadLetterDeliveryAsync(
        DeliveredRabbitMqMessage delivered,
        string reason,
        string? description,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(reason);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        if (_deadLetterExchange is null)
        {
            await RejectAsync(delivered.DeliveryTag, requeue: false, cancellationToken).ConfigureAwait(false);
            return;
        }

        var props = BuildDeadLetterProperties(delivered, reason, description);
        await _channelGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var channel = ActiveChannel
                          ?? throw new TransientBrokerException(
                              SourceName,
                              "RabbitMQ channel is not initialized.");

            var routingKey = _deadLetterRoutingKey ?? _queueName;
            await channel
                .BasicPublishAsync(
                    exchange: _deadLetterExchange,
                    routingKey: routingKey,
                    mandatory: false,
                    basicProperties: props,
                    body: delivered.Body,
                    cancellationToken: cancellationToken)
                .ConfigureAwait(false);

            await channel
                .BasicAckAsync(delivered.DeliveryTag, multiple: false, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception ex) when (RabbitMqConnectionHelper.IsTransientException(ex))
        {
            throw new TransientBrokerException(
                SourceName,
                $"RabbitMQ transient error while dead-lettering delivery tag {delivered.DeliveryTag}: {ex.Message}",
                ex);
        }
        finally
        {
            _channelGate.Release();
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

        _initialized = false;
    }

    private sealed record DeliveredRabbitMqMessage(
        ulong DeliveryTag,
        byte[] Body,
        Dictionary<string, object?>? RawHeaders,
        int DeliveryCount,
        string? MessageId,
        string? CorrelationId,
        string? Subject,
        string? ContentType,
        string? RoutingKey);
}
