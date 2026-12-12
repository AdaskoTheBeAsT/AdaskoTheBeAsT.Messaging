using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Amazon.EventBridge;
using Amazon.EventBridge.Model;

namespace AdaskoTheBeAsT.Messaging.AwsEventBridge;

public sealed class AwsEventBridgeMessagePublisher
    : IMessagePublisher,
        IDisposable
{
    private readonly AmazonEventBridgeClient? _ownedClient;
    private readonly IAmazonEventBridge _eventBridgeClient;
    private readonly string _eventBusName;
    private readonly string _source;
    private readonly string _detailType;
    private int _disposed;

    public AwsEventBridgeMessagePublisher(AwsEventBridgePublisherOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (string.IsNullOrWhiteSpace(options.PublisherName))
        {
            throw new ArgumentException("AwsEventBridgePublisherOptions.PublisherName is required.", nameof(options));
        }

        PublisherName = options.PublisherName.Trim();
        _eventBusName = string.IsNullOrWhiteSpace(options.EventBusName) ? "default" : options.EventBusName.Trim();
        _source = string.IsNullOrWhiteSpace(options.Source) ? "adaskothebeast.messaging" : options.Source.Trim();
        _detailType = string.IsNullOrWhiteSpace(options.DetailType) ? "Message" : options.DetailType.Trim();
        _ownedClient = AwsEventBridgeClientHelper.CreateClient(
            options.Region,
            options.ServiceUrl,
            options.AccessKeyId,
            options.SecretAccessKey);
        _eventBridgeClient = _ownedClient;
    }

    public AwsEventBridgeMessagePublisher(
        string publisherName,
        string eventBusName,
        IAmazonEventBridge eventBridgeClient,
        string source = "adaskothebeast.messaging",
        string detailType = "Message")
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(publisherName);
        ArgumentException.ThrowIfNullOrWhiteSpace(eventBusName);
        ArgumentNullException.ThrowIfNull(eventBridgeClient);

        PublisherName = publisherName.Trim();
        _eventBusName = eventBusName.Trim();
        _eventBridgeClient = eventBridgeClient;
        _source = string.IsNullOrWhiteSpace(source) ? "adaskothebeast.messaging" : source.Trim();
        _detailType = string.IsNullOrWhiteSpace(detailType) ? "Message" : detailType.Trim();
    }

    public string PublisherName { get; }

    public async Task PublishAsync(
        OutboundMessage message,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(message);

        var detail = message.GetBodyAsUtf8String();
        var entry = new PutEventsRequestEntry
        {
            EventBusName = _eventBusName,
            Source = _source,
            DetailType = !string.IsNullOrWhiteSpace(message.Subject) ? message.Subject.Trim() : _detailType,
            Detail = string.IsNullOrWhiteSpace(detail) ? "{}" : detail,
            Time = DateTime.UtcNow,
        };

        if (!string.IsNullOrWhiteSpace(message.TraceParent))
        {
            entry.TraceHeader = message.TraceParent.Trim();
        }

        try
        {
            var response = await _eventBridgeClient
                .PutEventsAsync(
                    new PutEventsRequest
                    {
                        Entries = [entry],
                    },
                    cancellationToken)
                .ConfigureAwait(false);

            if (response.FailedEntryCount > 0)
            {
                var firstError = response.Entries is { Count: > 0 }
                    ? $"{response.Entries[0].ErrorCode}: {response.Entries[0].ErrorMessage}"
                    : "unknown error";
                throw new TransientBrokerException(
                    PublisherName,
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"Amazon EventBridge rejected message '{message.MessageId ?? "(none)"}' ({firstError})."));
            }
        }
        catch (AmazonEventBridgeException ex) when (AwsEventBridgeClientHelper.IsTransientError(ex))
        {
            throw new TransientBrokerException(
                PublisherName,
                $"Amazon EventBridge transient error while publishing message '{message.MessageId ?? "(none)"}': {ex.Message}",
                ex);
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _ownedClient?.Dispose();
        }
    }
}
