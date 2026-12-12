using System;
using System.Collections.Generic;
using Confluent.Kafka;

namespace AdaskoTheBeAsT.Messaging.Kafka;

public sealed class KafkaSourceOptions
{
    public string SourceName { get; set; } = "kafka";

    public string BootstrapServers { get; set; } = string.Empty;

    public string Topic { get; set; } = string.Empty;

    public string GroupId { get; set; } = "messaging-consumer";

    public string? DeadLetterTopic { get; set; }

    public AutoOffsetReset AutoOffsetReset { get; set; } = AutoOffsetReset.Earliest;

    public int MaxPollIntervalMs { get; set; } = 300_000;

    public int SessionTimeoutMs { get; set; } = 45_000;

    public SecurityProtocol? SecurityProtocol { get; set; }

    public SaslMechanism? SaslMechanism { get; set; }

    public string? SaslUsername { get; set; }

    public string? SaslPassword { get; set; }

    public string? SslCaLocation { get; set; }

    public Dictionary<string, string> AdditionalConfig { get; } = [with(StringComparer.OrdinalIgnoreCase)];
}
