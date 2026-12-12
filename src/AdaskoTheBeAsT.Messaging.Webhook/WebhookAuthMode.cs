namespace AdaskoTheBeAsT.Messaging.Webhook;

public enum WebhookAuthMode
{
    /// <summary>
    /// No authentication header (only suitable for private VPC/cluster endpoints with network policy).
    /// </summary>
    None = 0,

    /// <summary>
    /// Signs every payload with HMAC-SHA256 timestamp and signature headers.
    /// </summary>
    HmacSha256 = 1,

    /// <summary>
    /// Acquires a Microsoft Entra ID client-credentials OAuth2 bearer token and sends <c>Authorization: Bearer ...</c>.
    /// </summary>
    EntraClientCredentials = 2,
}
