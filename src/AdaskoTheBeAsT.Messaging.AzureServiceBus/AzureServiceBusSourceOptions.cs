using System;
using Azure.Core;

namespace AdaskoTheBeAsT.Messaging.AzureServiceBus;

public sealed class AzureServiceBusSourceOptions
{
    public string SourceName { get; set; } = "azure-servicebus";

    public string? FullyQualifiedNamespace { get; set; }

    public string? QueueName { get; set; }

    public string? TopicName { get; set; }

    public string? SubscriptionName { get; set; }

    /// <summary>
    /// Optional connection string for local/dev testing. Prefer Managed Identity / Workload Identity via
    /// <see cref="FullyQualifiedNamespace"/> in production.
    /// </summary>
    public string? ConnectionString { get; set; }

    public string? ManagedIdentityClientId { get; set; }

    public TokenCredential? Credential { get; set; }

    public TimeSpan FallbackRenewInterval { get; set; } = TimeSpan.FromSeconds(20);
}
