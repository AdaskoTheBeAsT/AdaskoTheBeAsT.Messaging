using Azure.Core;
using Azure.Identity;

namespace AdaskoTheBeAsT.Messaging.AzureServiceBus;

internal static class AzureServiceBusCredentialFactory
{
    public static TokenCredential Create(
        TokenCredential? explicitCredential,
        string? managedIdentityClientId)
    {
        if (explicitCredential is not null)
        {
            return explicitCredential;
        }

        return !string.IsNullOrWhiteSpace(managedIdentityClientId)
            ? new ManagedIdentityCredential(ManagedIdentityId.FromUserAssignedClientId(managedIdentityClientId.Trim()))
            : new DefaultAzureCredential();
    }
}
