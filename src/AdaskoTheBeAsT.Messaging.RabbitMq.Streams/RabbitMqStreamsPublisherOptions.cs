namespace AdaskoTheBeAsT.Messaging.RabbitMq.Streams;

public sealed class RabbitMqStreamsPublisherOptions
{
    public string PublisherName { get; set; } = string.Empty;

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

    public string? ProducerReference { get; set; }

    public bool CreateStreamIfMissing { get; set; }

    public int ConfirmTimeoutSeconds { get; set; } = 30;
}
