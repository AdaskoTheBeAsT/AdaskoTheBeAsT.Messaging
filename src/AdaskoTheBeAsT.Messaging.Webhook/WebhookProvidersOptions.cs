using System.Collections.Generic;

namespace AdaskoTheBeAsT.Messaging.Webhook;

public sealed class WebhookProvidersOptions
{
    public const string SectionName = "Messaging:Webhook";

    public List<WebhookPublisherOptions> Publishers { get; } = [];
}
