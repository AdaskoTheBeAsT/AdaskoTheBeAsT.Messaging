using System.Collections.Generic;

namespace AdaskoTheBeAsT.Messaging.RabbitMq;

public sealed class RabbitMqProvidersOptions
{
    public const string SectionName = "Messaging:RabbitMq";

    public List<RabbitMqSourceOptions> Sources { get; } = [];

    public List<RabbitMqPublisherOptions> Publishers { get; } = [];
}
