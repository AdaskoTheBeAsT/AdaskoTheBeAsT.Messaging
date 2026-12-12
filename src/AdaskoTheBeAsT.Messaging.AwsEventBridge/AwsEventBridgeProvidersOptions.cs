using System.Collections.Generic;

namespace AdaskoTheBeAsT.Messaging.AwsEventBridge;

public sealed class AwsEventBridgeProvidersOptions
{
    public const string SectionName = "Messaging:Aws";

    public List<AwsEventBridgePublisherOptions> EventBridgePublishers { get; } = [];
}
