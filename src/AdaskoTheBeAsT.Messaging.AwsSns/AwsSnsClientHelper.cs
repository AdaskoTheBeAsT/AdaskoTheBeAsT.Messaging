using System.Net;
using Amazon;
using Amazon.Runtime;
using Amazon.SimpleNotificationService;

namespace AdaskoTheBeAsT.Messaging.AwsSns;

internal static class AwsSnsClientHelper
{
    public static AmazonSimpleNotificationServiceClient CreateClient(
        string? region,
        string? serviceUrl,
        string? accessKeyId,
        string? secretAccessKey)
    {
        var config = new AmazonSimpleNotificationServiceConfig();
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
            return new AmazonSimpleNotificationServiceClient(
                new BasicAWSCredentials(accessKeyId.Trim(), secretAccessKey.Trim()),
                config);
        }

        return new AmazonSimpleNotificationServiceClient(config);
    }

    public static bool IsTransientError(AmazonServiceException ex) =>
        ex.StatusCode is HttpStatusCode.RequestTimeout
            or HttpStatusCode.TooManyRequests
            or >= HttpStatusCode.InternalServerError;
}
