using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.AMQP;
using RabbitMQ.Stream.Client.Reliable;

namespace AdaskoTheBeAsT.Messaging.RabbitMq.Streams;

public sealed class RabbitMqStreamsMessagePublisher
    : IMessagePublisher,
        IAsyncDisposable
{
    private readonly RabbitMqStreamsPublisherOptions? _options;
    private readonly string _stream;
    private readonly TimeSpan _confirmTimeout;
    private readonly Func<Message, CancellationToken, Task<ConfirmationStatus>>? _sendOverride;
    private readonly SemaphoreSlim _initGate = new(1, 1);

    private readonly ConcurrentDictionary<Message, TaskCompletionSource<ConfirmationStatus>> _pendingConfirms =
        new(ReferenceEqualityComparer.Instance);

    private StreamSystem? _streamSystem;
    private Producer? _producer;
    private int _disposed;

    public RabbitMqStreamsMessagePublisher(RabbitMqStreamsPublisherOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (string.IsNullOrWhiteSpace(options.PublisherName))
        {
            throw new ArgumentException("RabbitMqStreamsPublisherOptions.PublisherName is required.", nameof(options));
        }

        if (string.IsNullOrWhiteSpace(options.HostName))
        {
            throw new ArgumentException("RabbitMqStreamsPublisherOptions.HostName is required.", nameof(options));
        }

        if (string.IsNullOrWhiteSpace(options.Stream))
        {
            throw new ArgumentException("RabbitMqStreamsPublisherOptions.Stream is required.", nameof(options));
        }

        PublisherName = options.PublisherName.Trim();
        _options = options;
        _stream = options.Stream.Trim();
        _confirmTimeout = TimeSpan.FromSeconds(Math.Clamp(options.ConfirmTimeoutSeconds, 1, 300));
    }

    internal RabbitMqStreamsMessagePublisher(
        string publisherName,
        string stream,
        Func<Message, CancellationToken, Task<ConfirmationStatus>> sendOverride,
        TimeSpan? confirmTimeout = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(publisherName);
        ArgumentException.ThrowIfNullOrWhiteSpace(stream);
        ArgumentNullException.ThrowIfNull(sendOverride);

        PublisherName = publisherName.Trim();
        _stream = stream.Trim();
        _sendOverride = sendOverride;
        _confirmTimeout = confirmTimeout ?? TimeSpan.FromSeconds(30);
    }

    public string PublisherName { get; }

    public async Task PublishAsync(
        OutboundMessage message,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(message);

        var streamMessage = BuildMessage(message);
        var status = _sendOverride is not null
            ? await _sendOverride(streamMessage, cancellationToken).ConfigureAwait(false)
            : await SendWithConfirmationAsync(
                    streamMessage,
                    message.MessageId ?? "(none)",
                    cancellationToken)
                .ConfigureAwait(false);

        if (status != ConfirmationStatus.Confirmed)
        {
            throw new TransientBrokerException(
                PublisherName,
                $"RabbitMQ Streams did not confirm message '{message.MessageId ?? "(none)"}' (status: {status}).");
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        foreach (var pending in _pendingConfirms.Values)
        {
            pending.TrySetCanceled();
        }

        _pendingConfirms.Clear();

        await _initGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        try
        {
            var producer = _producer;
            _producer = null;
            if (producer is not null)
            {
                try
                {
                    await producer.Close().ConfigureAwait(false);
                }
                catch (Exception ex) when (RabbitMqStreamsHelper.IsTransientException(ex)
                                           || ex is ObjectDisposedException)
                {
                    Trace.WriteLine($"Ignored RabbitMQ Streams producer close error during disposal: {ex.Message}");
                }
            }

            var system = _streamSystem;
            _streamSystem = null;
            if (system is not null)
            {
                try
                {
                    await system.Close().ConfigureAwait(false);
                }
                catch (Exception ex) when (RabbitMqStreamsHelper.IsTransientException(ex)
                                           || ex is ObjectDisposedException)
                {
                    Trace.WriteLine($"Ignored RabbitMQ Streams system close error during disposal: {ex.Message}");
                }

                await system.DisposeAsync().ConfigureAwait(false);
            }
        }
        finally
        {
            _initGate.Release();
        }

        _initGate.Dispose();
    }

    private static Message BuildMessage(OutboundMessage message)
    {
        var appProps = new ApplicationProperties();

        if (message.Headers is not null)
        {
            foreach (var pair in message.Headers.Where(static kv =>
                         !string.IsNullOrWhiteSpace(kv.Key) && kv.Value is not null))
            {
                appProps[pair.Key.Trim()] = pair.Value;
            }
        }

        if (!string.IsNullOrWhiteSpace(message.TraceParent))
        {
            appProps[MessagingHeaderNames.TraceParent] = message.TraceParent.Trim();
        }

        if (!string.IsNullOrWhiteSpace(message.TraceState))
        {
            appProps[MessagingHeaderNames.TraceState] = message.TraceState.Trim();
        }

        return new Message(message.Body.ToArray())
        {
            Properties = new Properties
            {
                ContentType = string.IsNullOrWhiteSpace(message.ContentType) ? "application/json" : message.ContentType,
                MessageId = string.IsNullOrWhiteSpace(message.MessageId) ? null : message.MessageId.Trim(),
                CorrelationId = string.IsNullOrWhiteSpace(message.CorrelationId) ? null : message.CorrelationId.Trim(),
                Subject = string.IsNullOrWhiteSpace(message.Subject) ? null : message.Subject.Trim(),
                GroupId = string.IsNullOrWhiteSpace(message.PartitionKey) ? null : message.PartitionKey.Trim(),
            },
            ApplicationProperties = appProps,
        };
    }

    private async Task<ConfirmationStatus> SendWithConfirmationAsync(
        Message message,
        string messageId,
        CancellationToken cancellationToken)
    {
        var producer = await EnsureProducerAsync(cancellationToken).ConfigureAwait(false);
        var confirmTcs = new TaskCompletionSource<ConfirmationStatus>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        _pendingConfirms[message] = confirmTcs;

        try
        {
            await producer.Send(message).ConfigureAwait(false);
            return await confirmTcs.Task
                .WaitAsync(_confirmTimeout, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (TimeoutException ex)
        {
            throw new TransientBrokerException(
                PublisherName,
                $"Timed out waiting for RabbitMQ Streams publish confirmation for message '{messageId}'.",
                ex);
        }
        catch (Exception ex) when (RabbitMqStreamsHelper.IsTransientException(ex))
        {
            throw new TransientBrokerException(
                PublisherName,
                $"RabbitMQ Streams transient error while publishing message '{messageId}': {ex.Message}",
                ex);
        }
        finally
        {
            _pendingConfirms.TryRemove(message, out _);
        }
    }

    private async Task<Producer> EnsureProducerAsync(CancellationToken cancellationToken)
    {
        await _initGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_producer is not null)
            {
                return _producer;
            }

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

            var producerName = !string.IsNullOrWhiteSpace(opts.ProducerReference)
                ? opts.ProducerReference.Trim()
                : $"messaging-publisher-{PublisherName}";

            var producerConfig = new ProducerConfig(system, _stream)
            {
                ClientProvidedName = producerName,
                ConfirmationHandler = OnConfirmationAsync,
            };

            _producer = await Producer.Create(producerConfig).ConfigureAwait(false);
            return _producer;
        }
        catch (Exception ex) when (RabbitMqStreamsHelper.IsTransientException(ex))
        {
            throw new TransientBrokerException(
                PublisherName,
                $"RabbitMQ Streams transient error while initializing producer for stream '{_stream}': {ex.Message}",
                ex);
        }
        finally
        {
            _initGate.Release();
        }
    }

    private Task OnConfirmationAsync(MessagesConfirmation confirmation)
    {
        if (confirmation.Messages is not null)
        {
            foreach (var confirmedMessage in confirmation.Messages)
            {
                if (_pendingConfirms.TryRemove(confirmedMessage, out var tcs))
                {
                    tcs.TrySetResult(confirmation.Status);
                }
            }
        }

        return Task.CompletedTask;
    }
}
