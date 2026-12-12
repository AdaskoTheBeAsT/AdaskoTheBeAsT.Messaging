using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;

namespace AdaskoTheBeAsT.Messaging.Abstractions;

public interface IMessagePublisherResolver
{
    IReadOnlyCollection<string> PublisherNames { get; }

    bool TryGetPublisher(
        string? publisherName,
        [NotNullWhen(true)] out IMessagePublisher? publisher);

    IMessagePublisher GetRequiredPublisher(string? publisherName = null);
}
