using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using Microsoft.Extensions.Options;

namespace AdaskoTheBeAsT.Messaging.Abstractions;

public sealed class MessagePublisherResolver : IMessagePublisherResolver
{
    private readonly Dictionary<string, IMessagePublisher> _publishers;
    private readonly string? _defaultPublisherName;

    public MessagePublisherResolver(
        IEnumerable<IMessagePublisher> publishers,
        IOptions<MessagingOptions>? options = null)
    {
        ArgumentNullException.ThrowIfNull(publishers);

        _publishers = [with(StringComparer.OrdinalIgnoreCase)];
        foreach (var publisher in publishers)
        {
            ArgumentNullException.ThrowIfNull(publisher);
            if (string.IsNullOrWhiteSpace(publisher.PublisherName))
            {
                throw new ArgumentException(
                    "Message publisher PublisherName cannot be null or whitespace.",
                    nameof(publishers));
            }

            var normalizedName = publisher.PublisherName.Trim();
            if (!_publishers.TryAdd(normalizedName, publisher))
            {
                throw new InvalidOperationException(
                    $"Duplicate message publisher registration for PublisherName '{normalizedName}'.");
            }
        }

        var configuredDefault = options?.Value.DefaultPublisherName;
        _defaultPublisherName = string.IsNullOrWhiteSpace(configuredDefault)
            ? null
            : configuredDefault.Trim();
    }

    public IReadOnlyCollection<string> PublisherNames => _publishers.Keys;

    public bool TryGetPublisher(
        string? publisherName,
        [NotNullWhen(true)] out IMessagePublisher? publisher)
    {
        if (!string.IsNullOrWhiteSpace(publisherName))
        {
            return _publishers.TryGetValue(publisherName.Trim(), out publisher);
        }

        if (_defaultPublisherName is not null)
        {
            return _publishers.TryGetValue(_defaultPublisherName, out publisher);
        }

        if (_publishers.Count == 1)
        {
            publisher = _publishers.Values.First();
            return true;
        }

        publisher = null;
        return false;
    }

    public IMessagePublisher GetRequiredPublisher(string? publisherName = null)
    {
        if (TryGetPublisher(publisherName, out var publisher))
        {
            return publisher;
        }

        var missingName = !string.IsNullOrWhiteSpace(publisherName)
            ? publisherName.Trim()
            : _defaultPublisherName ?? "(default)";
        throw new MessagePublisherNotFoundException(missingName);
    }
}
