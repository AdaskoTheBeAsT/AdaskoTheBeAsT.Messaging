using Google.Api.Gax;
using Grpc.Core;

namespace AdaskoTheBeAsT.Messaging.GoogleCloudPubSub;

internal static class GoogleCloudPubSubClientHelper
{
    public static ClientSettings ResolveClientSettings(
        string? endpoint,
        bool useEmulator)
    {
        var trimmedEndpoint = string.IsNullOrWhiteSpace(endpoint) ? null : endpoint.Trim();
        if (useEmulator && trimmedEndpoint is not null)
        {
            return new ClientSettings(
                trimmedEndpoint,
                ChannelCredentials.Insecure,
                EmulatorDetection.None);
        }

        var detection = useEmulator
            ? EmulatorDetection.EmulatorOnly
            : EmulatorDetection.EmulatorOrProduction;
        return new ClientSettings(
            trimmedEndpoint,
            ChannelCredentials: null,
            detection);
    }

    internal readonly record struct ClientSettings(
        string? Endpoint,
        ChannelCredentials? ChannelCredentials,
        EmulatorDetection EmulatorDetection);
}
