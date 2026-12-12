namespace AdaskoTheBeAsT.Messaging.RabbitMq;

public sealed class RabbitMqSourceOptions
{
    public string SourceName { get; set; } = "rabbitmq";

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

    public string QueueName { get; set; } = string.Empty;

    public bool DeclareQueue { get; set; }

    public bool DurableQueue { get; set; } = true;

    public string? DeadLetterExchange { get; set; }

    public string? DeadLetterRoutingKey { get; set; }

    public ushort PrefetchCount { get; set; } = 16;
}
