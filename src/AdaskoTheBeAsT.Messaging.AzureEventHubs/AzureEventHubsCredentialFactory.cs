using Azure.Core;
using Azure.Identity;

namespace AdaskoTheBeAsT.Messaging.AzureEventHubs;

internal static class AzureEventHubsCredentialFactory
{
    public static TokenCredential Create(
        TokenCredential? explicitCredential,
        string? managedIdentityClientId) =>
        explicitCredential
        ?? (!string.IsNullOrWhiteSpace(managedIdentityClientId)
            ? new ManagedIdentityCredential(ManagedIdentityId.FromUserAssignedClientId(managedIdentityClientId.Trim()))
            : new DefaultAzureCredential());
}
