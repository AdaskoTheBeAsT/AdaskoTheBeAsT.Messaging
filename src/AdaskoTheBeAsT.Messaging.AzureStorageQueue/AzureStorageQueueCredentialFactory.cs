using Azure.Core;
using Azure.Identity;

namespace AdaskoTheBeAsT.Messaging.AzureStorageQueue;

internal static class AzureStorageQueueCredentialFactory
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

    public static bool IsTransientStatusCode(int statusCode) => statusCode is 408 or 429 or >= 500;
}
