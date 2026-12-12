namespace AdaskoTheBeAsT.Messaging.RabbitMq.Streams;

public sealed class RabbitMqStreamsSourceOptions
{
    public string SourceName { get; set; } = "rabbitmq-streams";

    public string HostName { get; set; } = "localhost";

    public int Port { get; set; } = 5552;

    public string VirtualHost { get; set; } = "/";

    public string UserName { get; set; } = "guest";

    public string Password { get; set; } = "guest";

    public bool UseTls { get; set; }

    /// <summary>
    /// Routes advertised broker stream endpoints back to <see cref="HostName"/>:<see cref="Port"/>.
    /// Useful when connecting through Docker/NAT port mappings or load balancers.
    /// </summary>
    public bool ResolveToConfiguredEndpoint { get; set; }

    public string? ClientProvidedName { get; set; }

    public string Stream { get; set; } = string.Empty;

    public string ConsumerName { get; set; } = "messaging-consumer";

    public string? DeadLetterStream { get; set; }

    public bool CreateStreamIfMissing { get; set; }

    public bool StartFromFirst { get; set; } = true;

    public ushort InitialCredits { get; set; } = 16;
}
