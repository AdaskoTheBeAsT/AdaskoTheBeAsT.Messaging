using System;
using System.Collections.Generic;
using Confluent.Kafka;

namespace AdaskoTheBeAsT.Messaging.Kafka;

public sealed class KafkaPublisherOptions
{
    public string PublisherName { get; set; } = string.Empty;

    public string BootstrapServers { get; set; } = string.Empty;

    public string Topic { get; set; } = string.Empty;

    public Acks Acks { get; set; } = Acks.All;

    public bool EnableIdempotence { get; set; } = true;

    public int MessageTimeoutMs { get; set; } = 30_000;

    public SecurityProtocol? SecurityProtocol { get; set; }

    public SaslMechanism? SaslMechanism { get; set; }

    public string? SaslUsername { get; set; }

    public string? SaslPassword { get; set; }

    public string? SslCaLocation { get; set; }

    public Dictionary<string, string> AdditionalConfig { get; } = [with(StringComparer.OrdinalIgnoreCase)];
}
