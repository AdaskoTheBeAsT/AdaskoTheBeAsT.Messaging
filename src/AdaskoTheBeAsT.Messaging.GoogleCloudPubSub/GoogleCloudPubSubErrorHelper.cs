using Grpc.Core;

namespace AdaskoTheBeAsT.Messaging.GoogleCloudPubSub;

internal static class GoogleCloudPubSubErrorHelper
{
    public static bool IsTransientGrpcError(RpcException ex) =>
        ex.StatusCode is StatusCode.Unavailable
            or StatusCode.DeadlineExceeded
            or StatusCode.ResourceExhausted
            or StatusCode.Aborted
            or StatusCode.Internal;
}
