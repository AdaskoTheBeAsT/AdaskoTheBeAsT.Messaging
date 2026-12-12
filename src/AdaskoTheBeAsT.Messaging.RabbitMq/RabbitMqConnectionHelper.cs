using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Net.Sockets;
using System.Text;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace AdaskoTheBeAsT.Messaging.RabbitMq;

internal static class RabbitMqConnectionHelper
{
#pragma warning disable S107 // Internal connection factory helper maps flat options fields to ConnectionFactory.
    public static ConnectionFactory CreateFactory(
        string? connectionString,
        string hostName,
        int port,
        string virtualHost,
        string userName,
        string password,
        bool useTls,
        string? clientProvidedName)
    {
        var factory = new ConnectionFactory
        {
            AutomaticRecoveryEnabled = true,
            TopologyRecoveryEnabled = true,
            ClientProvidedName = string.IsNullOrWhiteSpace(clientProvidedName)
                ? "AdaskoTheBeAsT.Messaging"
                : clientProvidedName.Trim(),
        };

        if (!string.IsNullOrWhiteSpace(connectionString))
        {
            factory.Uri = new Uri(connectionString.Trim(), UriKind.Absolute);
        }
        else
        {
            var defaultPort = useTls ? AmqpTcpEndpoint.DefaultAmqpSslPort : AmqpTcpEndpoint.UseDefaultPort;
            factory.HostName = string.IsNullOrWhiteSpace(hostName) ? "localhost" : hostName.Trim();
            factory.Port = port > 0 ? port : defaultPort;
            factory.VirtualHost = string.IsNullOrWhiteSpace(virtualHost) ? "/" : virtualHost.Trim();
            factory.UserName = userName;
            factory.Password = password;
            if (useTls)
            {
                factory.Ssl = new SslOption
                {
                    Enabled = true,
                    ServerName = factory.HostName,
                };
            }
        }

        return factory;
    }
#pragma warning restore S107

    public static Dictionary<string, string> ExtractHeaders(IDictionary<string, object?>? headers)
    {
        var result = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (headers is null
            || headers.Count == 0)
        {
            return result;
        }

        foreach (var pair in headers)
        {
            if (string.IsNullOrWhiteSpace(pair.Key)
                || pair.Value is null)
            {
                continue;
            }

            var value = pair.Value switch
            {
                string s => s,
                byte[] bytes => Encoding.UTF8.GetString(bytes),
                ReadOnlyMemory<byte> memory => Encoding.UTF8.GetString(memory.Span),
                _ => Convert.ToString(pair.Value, CultureInfo.InvariantCulture),
            };

            if (!string.IsNullOrWhiteSpace(value))
            {
                result[pair.Key] = value.Trim();
            }
        }

        return result;
    }

    public static int ResolveDeliveryCount(
        IDictionary<string, object?>? headers,
        bool redelivered)
    {
        if (headers is not null
            && headers.TryGetValue("x-delivery-count", out var raw)
            && raw is not null)
        {
            var count = raw switch
            {
                long l => l,
                int i => i,
                short s => s,
                byte b => b,
                ulong ul => checked((long)ul),
                _ => 0L,
            };

            if (count > 0)
            {
                return (int)Math.Min(int.MaxValue, count + 1);
            }
        }

        return redelivered ? 2 : 1;
    }

    public static bool IsTransientException(Exception ex) =>
        ex is BrokerUnreachableException
            or AlreadyClosedException
            or OperationInterruptedException
            or PublishException
            or SocketException
            or IOException
            or TimeoutException;
}
