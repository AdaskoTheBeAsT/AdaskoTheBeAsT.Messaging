using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using Confluent.Kafka;

namespace AdaskoTheBeAsT.Messaging.Kafka;

internal static class KafkaConfigHelper
{
    public static ConsumerConfig BuildConsumerConfig(KafkaSourceOptions options)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = options.BootstrapServers.Trim(),
            GroupId = options.GroupId.Trim(),
            AutoOffsetReset = options.AutoOffsetReset,
            EnableAutoCommit = false,
            EnableAutoOffsetStore = false,
            MaxPollIntervalMs = Math.Max(10_000, options.MaxPollIntervalMs),
            SessionTimeoutMs = Math.Max(6_000, options.SessionTimeoutMs),
        };

        ApplySecurity(
            config,
            options.SecurityProtocol,
            options.SaslMechanism,
            options.SaslUsername,
            options.SaslPassword,
            options.SslCaLocation,
            options.AdditionalConfig);

        return config;
    }

    public static ProducerConfig BuildProducerConfig(KafkaPublisherOptions options)
    {
        var config = new ProducerConfig
        {
            BootstrapServers = options.BootstrapServers.Trim(),
            Acks = options.Acks,
            EnableIdempotence = options.EnableIdempotence,
            MessageTimeoutMs = Math.Max(1_000, options.MessageTimeoutMs),
        };

        ApplySecurity(
            config,
            options.SecurityProtocol,
            options.SaslMechanism,
            options.SaslUsername,
            options.SaslPassword,
            options.SslCaLocation,
            options.AdditionalConfig);

        return config;
    }

    public static ProducerConfig BuildDeadLetterProducerConfig(KafkaSourceOptions options)
    {
        var config = new ProducerConfig
        {
            BootstrapServers = options.BootstrapServers.Trim(),
            Acks = Acks.All,
            EnableIdempotence = true,
            MessageTimeoutMs = 30_000,
        };

        ApplySecurity(
            config,
            options.SecurityProtocol,
            options.SaslMechanism,
            options.SaslUsername,
            options.SaslPassword,
            options.SslCaLocation,
            options.AdditionalConfig);

        return config;
    }

    public static Dictionary<string, string> ExtractHeaders(Headers? headers)
    {
        var result = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (headers is null
            || headers.Count == 0)
        {
            return result;
        }

        foreach (var header in headers)
        {
            var bytes = header.GetValueBytes();
            if (bytes is null
                || bytes.Length == 0)
            {
                continue;
            }

            var value = Encoding.UTF8.GetString(bytes);
            if (!string.IsNullOrWhiteSpace(value))
            {
                result[header.Key] = value.Trim();
            }
        }

        return result;
    }

    public static void AddHeader(
        Headers headers,
        string key,
        string value) =>
        headers.Add(key, Encoding.UTF8.GetBytes(value));

    public static bool IsTransientError(Error error) =>
        error is { IsFatal: false }
        && error.Code is not (ErrorCode.TopicAuthorizationFailed
            or ErrorCode.GroupAuthorizationFailed
            or ErrorCode.ClusterAuthorizationFailed
            or ErrorCode.SaslAuthenticationFailed
            or ErrorCode.InvalidConfig);

    private static void ApplySecurity(
        ClientConfig config,
        SecurityProtocol? securityProtocol,
        SaslMechanism? saslMechanism,
        string? saslUsername,
        string? saslPassword,
        string? sslCaLocation,
        IReadOnlyDictionary<string, string> additionalConfig)
    {
        if (securityProtocol.HasValue)
        {
            config.SecurityProtocol = securityProtocol.Value;
        }

        if (saslMechanism.HasValue)
        {
            config.SaslMechanism = saslMechanism.Value;
        }

        if (!string.IsNullOrWhiteSpace(saslUsername))
        {
            config.SaslUsername = saslUsername.Trim();
        }

        if (!string.IsNullOrWhiteSpace(saslPassword))
        {
            config.SaslPassword = saslPassword;
        }

        if (!string.IsNullOrWhiteSpace(sslCaLocation))
        {
            config.SslCaLocation = sslCaLocation.Trim();
        }

        foreach (var pair in additionalConfig.Where(static kv => !string.IsNullOrWhiteSpace(kv.Key)))
        {
            config.Set(pair.Key.Trim(), pair.Value);
        }
    }
}
