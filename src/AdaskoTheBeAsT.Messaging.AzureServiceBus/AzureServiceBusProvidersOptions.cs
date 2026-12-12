using System.Collections.Generic;

namespace AdaskoTheBeAsT.Messaging.AzureServiceBus;

public sealed class AzureServiceBusProvidersOptions
{
    public const string SectionName = "Messaging:Azure";

    public List<AzureServiceBusSourceOptions> ServiceBusSources { get; } = [];

    public List<AzureServiceBusPublisherOptions> ServiceBusPublishers { get; } = [];
}
