using System.Net;
using Amazon;
using Amazon.Runtime;
using Amazon.SQS;

namespace AdaskoTheBeAsT.Messaging.AwsSqs;

internal static class AwsSqsClientHelper
{
    public static AmazonSQSClient CreateClient(
        string? region,
        string? serviceUrl,
        string? accessKeyId,
        string? secretAccessKey)
    {
        var config = new AmazonSQSConfig();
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
            return new AmazonSQSClient(
                new BasicAWSCredentials(accessKeyId.Trim(), secretAccessKey.Trim()),
                config);
        }

        return new AmazonSQSClient(config);
    }

    public static bool IsTransientError(AmazonServiceException ex) =>
        ex.StatusCode is HttpStatusCode.RequestTimeout
            or HttpStatusCode.TooManyRequests
            or >= HttpStatusCode.InternalServerError;
}
