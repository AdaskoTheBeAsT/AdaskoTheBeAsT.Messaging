using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading.Tasks;
using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.AMQP;

namespace AdaskoTheBeAsT.Messaging.RabbitMq.Streams;

internal static class RabbitMqStreamsHelper
{
    public static StreamSystemConfig BuildSystemConfig(RabbitMqStreamsPublisherOptions options) =>
        BuildSystemConfig(
            options.HostName,
            options.Port,
            options.VirtualHost,
            options.UserName,
            options.Password,
            options.UseTls,
            options.ResolveToConfiguredEndpoint,
            options.ClientProvidedName);

    public static StreamSystemConfig BuildSystemConfig(RabbitMqStreamsSourceOptions options) =>
        BuildSystemConfig(
            options.HostName,
            options.Port,
            options.VirtualHost,
            options.UserName,
            options.Password,
            options.UseTls,
            options.ResolveToConfiguredEndpoint,
            options.ClientProvidedName);

#pragma warning disable S107 // Internal connection factory helper maps flat options fields to StreamSystemConfig.
    public static StreamSystemConfig BuildSystemConfig(
        string hostName,
        int port,
        string virtualHost,
        string userName,
        string password,
        bool useTls,
        bool resolveToConfiguredEndpoint,
        string? clientProvidedName)
    {
        var resolvedHost = string.IsNullOrWhiteSpace(hostName) ? "localhost" : hostName.Trim();
        var defaultPort = useTls ? 5551 : 5552;
        var resolvedPort = port > 0 ? port : defaultPort;
        EndPoint endpoint = IPAddress.TryParse(resolvedHost, out var ip)
            ? new IPEndPoint(ip, resolvedPort)
            : new DnsEndPoint(resolvedHost, resolvedPort);

        var config = new StreamSystemConfig
        {
            Endpoints = [endpoint],
            VirtualHost = string.IsNullOrWhiteSpace(virtualHost) ? "/" : virtualHost.Trim(),
            UserName = userName,
            Password = password,
            ClientProvidedName = string.IsNullOrWhiteSpace(clientProvidedName)
                ? "AdaskoTheBeAsT.Messaging"
                : clientProvidedName.Trim(),
        };

        if (useTls)
        {
            config.Ssl = new SslOption
            {
                Enabled = true,
                ServerName = resolvedHost,
            };
        }

        if (resolveToConfiguredEndpoint)
        {
            config.AddressResolver = new AddressResolver(endpoint);
        }

        return config;
    }
#pragma warning restore S107

    public static async Task<StreamSystem> CreateSystemAndEnsureStreamAsync(
        StreamSystemConfig systemConfig,
        string stream,
        bool createStreamIfMissing)
    {
        var system = await StreamSystem.Create(systemConfig).ConfigureAwait(false);
        await EnsureStreamExistsAsync(system, stream, createStreamIfMissing).ConfigureAwait(false);
        return system;
    }

    public static async Task EnsureStreamExistsAsync(
        StreamSystem system,
        string stream,
        bool createStreamIfMissing)
    {
        if (createStreamIfMissing
            && !await system.StreamExists(stream).ConfigureAwait(false))
        {
            await system.CreateStream(new StreamSpec(stream)).ConfigureAwait(false);
        }
    }

    public static Dictionary<string, string> ExtractHeaders(IReadOnlyDictionary<string, object>? properties)
    {
        var result = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (properties is null
            || properties.Count == 0)
        {
            return result;
        }

        foreach (var pair in properties)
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
                _ => Convert.ToString(pair.Value, CultureInfo.InvariantCulture),
            };

            if (!string.IsNullOrWhiteSpace(value))
            {
                result[pair.Key] = value.Trim();
            }
        }

        return result;
    }

    public static bool IsTransientException(Exception ex) =>
        ex is StreamSystemInitialisationException
            or ProtocolException
            or SocketException
            or IOException
            or TimeoutException;
}
