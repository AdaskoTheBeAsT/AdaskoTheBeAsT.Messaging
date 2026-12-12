using System.Collections.Generic;

namespace AdaskoTheBeAsT.Messaging.Kafka;

public sealed class KafkaProvidersOptions
{
    public const string SectionName = "Messaging:Kafka";

    public List<KafkaSourceOptions> Sources { get; } = [];

    public List<KafkaPublisherOptions> Publishers { get; } = [];
}
