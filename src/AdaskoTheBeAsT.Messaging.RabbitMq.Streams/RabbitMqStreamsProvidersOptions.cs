using System.Collections.Generic;

namespace AdaskoTheBeAsT.Messaging.RabbitMq.Streams;

public sealed class RabbitMqStreamsProvidersOptions
{
    public const string SectionName = "Messaging:RabbitMqStreams";

    public List<RabbitMqStreamsSourceOptions> Sources { get; } = [];

    public List<RabbitMqStreamsPublisherOptions> Publishers { get; } = [];
}
