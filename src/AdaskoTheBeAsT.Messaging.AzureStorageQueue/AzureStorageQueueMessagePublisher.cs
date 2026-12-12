using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Azure;
using Azure.Storage.Queues;

namespace AdaskoTheBeAsT.Messaging.AzureStorageQueue;

public sealed class AzureStorageQueueMessagePublisher : IMessagePublisher
{
    private readonly QueueClient _queueClient;
    private readonly TimeSpan? _timeToLive;
    private readonly bool _base64EncodePayload;

    public AzureStorageQueueMessagePublisher(AzureStorageQueuePublisherOptions options)
        : this(
            ValidatePublisherName(options),
            CreateQueueClient(options),
            options.TimeToLive,
            options.Base64EncodePayload)
    {
    }

    public AzureStorageQueueMessagePublisher(
        string publisherName,
        QueueClient queueClient,
        TimeSpan? timeToLive = null,
        bool base64EncodePayload = false)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(publisherName);
        ArgumentNullException.ThrowIfNull(queueClient);

        PublisherName = publisherName.Trim();
        _queueClient = queueClient;
        _timeToLive = timeToLive;
        _base64EncodePayload = base64EncodePayload;
    }

    public string PublisherName { get; }

    public async Task PublishAsync(
        OutboundMessage message,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);

        var payload = _base64EncodePayload
            ? Convert.ToBase64String(message.Body.Span)
            : message.GetBodyAsUtf8String();

        try
        {
            await _queueClient
                .SendMessageAsync(
                    payload,
                    visibilityTimeout: null,
                    timeToLive: _timeToLive,
                    cancellationToken: cancellationToken)
                .ConfigureAwait(false);
        }
        catch (RequestFailedException ex) when (AzureStorageQueueCredentialFactory.IsTransientStatusCode(ex.Status))
        {
            throw new TransientBrokerException(
                PublisherName,
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Azure Storage Queue transient error (HTTP {ex.Status}) while publishing message '{message.MessageId ?? "(none)"}': {ex.Message}"),
                ex);
        }
    }

    private static string ValidatePublisherName(AzureStorageQueuePublisherOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (string.IsNullOrWhiteSpace(options.PublisherName))
        {
            throw new ArgumentException(
                "AzureStorageQueuePublisherOptions.PublisherName is required.",
                nameof(options));
        }

        return options.PublisherName.Trim();
    }

    private static QueueClient CreateQueueClient(AzureStorageQueuePublisherOptions options)
    {
        if (!string.IsNullOrWhiteSpace(options.QueueUri))
        {
            var credential = AzureStorageQueueCredentialFactory.Create(
                options.Credential,
                options.ManagedIdentityClientId);
            return new QueueClient(new Uri(options.QueueUri.Trim(), UriKind.Absolute), credential);
        }

        if (!string.IsNullOrWhiteSpace(options.ConnectionString)
            && !string.IsNullOrWhiteSpace(options.QueueName))
        {
            return new QueueClient(options.ConnectionString.Trim(), options.QueueName.Trim());
        }

        throw new ArgumentException(
            "Either QueueUri or ConnectionString + QueueName is required for Azure Storage Queue publisher.",
            nameof(options));
    }
}
