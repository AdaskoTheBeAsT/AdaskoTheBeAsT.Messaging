using System.Collections.Generic;

namespace AdaskoTheBeAsT.Messaging.AwsSqs;

public sealed class AwsSqsProvidersOptions
{
    public const string SectionName = "Messaging:Aws";

    public List<AwsSqsSourceOptions> SqsSources { get; } = [];

    public List<AwsSqsPublisherOptions> SqsPublishers { get; } = [];
}
