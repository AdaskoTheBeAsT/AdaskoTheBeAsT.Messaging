using System.Collections.Generic;

namespace AdaskoTheBeAsT.Messaging.AwsSns;

public sealed class AwsSnsProvidersOptions
{
    public const string SectionName = "Messaging:Aws";

    public List<AwsSnsPublisherOptions> SnsPublishers { get; } = [];
}
