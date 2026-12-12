using System.Net;
using Amazon;
using Amazon.EventBridge;
using Amazon.Runtime;

namespace AdaskoTheBeAsT.Messaging.AwsEventBridge;

internal static class AwsEventBridgeClientHelper
{
    public static AmazonEventBridgeClient CreateClient(
        string? region,
        string? serviceUrl,
        string? accessKeyId,
        string? secretAccessKey)
    {
        var config = new AmazonEventBridgeConfig();
        if (!string.IsNullOrWhiteSpace(region))
        {
            config.RegionEndpoint = RegionEndpoint.GetBySystemName(region.Trim());
        }

        if (!string.IsNullOrWhiteSpace(serviceUrl))
        {
            config.ServiceURL = serviceUrl.Trim();
            if (!string.IsNullOrWhiteSpace(region))
            {
                config.AuthenticationRegion = region.Trim();
            }
        }

        if (!string.IsNullOrWhiteSpace(accessKeyId)
            && !string.IsNullOrWhiteSpace(secretAccessKey))
        {
            return new AmazonEventBridgeClient(
                new BasicAWSCredentials(accessKeyId.Trim(), secretAccessKey.Trim()),
                config);
        }

        return new AmazonEventBridgeClient(config);
    }

    public static bool IsTransientError(AmazonServiceException ex) =>
        ex.StatusCode is HttpStatusCode.RequestTimeout
            or HttpStatusCode.TooManyRequests
            or >= HttpStatusCode.InternalServerError;
}
