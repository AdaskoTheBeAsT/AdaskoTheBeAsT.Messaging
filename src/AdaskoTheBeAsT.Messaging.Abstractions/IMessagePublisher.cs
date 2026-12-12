using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Messaging.Abstractions;

/// <summary>
/// Publishes <see cref="OutboundMessage"/> payloads to a configured broker queue, topic, event bus, stream, or webhook.
/// </summary>
public interface IMessagePublisher
{
    string PublisherName { get; }

    Task PublishAsync(
        OutboundMessage message,
        CancellationToken cancellationToken = default);
}
