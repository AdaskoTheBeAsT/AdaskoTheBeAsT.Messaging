namespace AdaskoTheBeAsT.Messaging.RabbitMq;

public sealed class RabbitMqPublisherOptions
{
    public string PublisherName { get; set; } = string.Empty;

    /// <summary>
    /// Optional AMQP URI (e.g. <c>amqp://user:pass@host:5672/vhost</c> or <c>amqps://...</c>).
    /// Takes precedence over discrete host/port/credential settings when specified.
    /// </summary>
    public string? ConnectionString { get; set; }

    public string HostName { get; set; } = "localhost";

    public int Port { get; set; } = 5672;

    public string VirtualHost { get; set; } = "/";

    public string UserName { get; set; } = "guest";

    public string Password { get; set; } = "guest";

    public bool UseTls { get; set; }

    public string? ClientProvidedName { get; set; }

    /// <summary>
    /// Target exchange name. Leave empty to publish through the default direct exchange using <see cref="RoutingKey"/> as the queue name.
    /// </summary>
    public string Exchange { get; set; } = string.Empty;

    public string RoutingKey { get; set; } = string.Empty;

    public bool DeclareExchange { get; set; }

    public string ExchangeType { get; set; } = "topic";

    public bool DurableExchange { get; set; } = true;

    public bool PersistentMessages { get; set; } = true;

    public bool EnablePublisherConfirms { get; set; } = true;
}
