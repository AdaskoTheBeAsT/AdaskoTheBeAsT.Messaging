using System;

namespace AdaskoTheBeAsT.Messaging.Webhook;

public sealed class WebhookPublisherOptions
{
    public string PublisherName { get; set; } = string.Empty;

    public string EndpointUri { get; set; } = string.Empty;

    public WebhookAuthMode AuthMode { get; set; } = WebhookAuthMode.HmacSha256;

    public string? HmacSecret { get; set; }

    public string TimestampHeaderName { get; set; } = WebhookHmacSigner.DefaultTimestampHeaderName;

    public string SignatureHeaderName { get; set; } = WebhookHmacSigner.DefaultSignatureHeaderName;

    public string MessageIdHeaderName { get; set; } = "X-Message-Id";

    public string CorrelationIdHeaderName { get; set; } = "X-Correlation-Id";

    public string SubjectHeaderName { get; set; } = "X-Message-Subject";

    public string? EntraTenantId { get; set; }

    public string? EntraClientId { get; set; }

    public string? EntraClientSecret { get; set; }

    public string? EntraScope { get; set; }

    public int TimeoutSeconds { get; set; } = 15;

    /// <summary>
    /// When <see langword="false" /> (default), DNS resolution blocks loopback, RFC1918 private networks, link-local,
    /// and cloud metadata endpoints (<c>169.254.169.254</c>) to prevent SSRF.
    /// </summary>
    public bool AllowPrivateNetworkTargets { get; set; }

    /// <summary>
    /// Permits plain <c>http://</c> endpoints for local testing only. Leave <see langword="false" /> in production.
    /// </summary>
    public bool AllowInsecureHttpForTesting { get; set; }

    internal Uri ValidateAndGetEndpointUri(string paramName = "options")
    {
        if (string.IsNullOrWhiteSpace(PublisherName))
        {
            throw new ArgumentException("WebhookPublisherOptions.PublisherName is required.", paramName);
        }

        if (string.IsNullOrWhiteSpace(EndpointUri)
            || !Uri.TryCreate(EndpointUri.Trim(), UriKind.Absolute, out var uri))
        {
            throw new ArgumentException("WebhookPublisherOptions.EndpointUri must be an absolute URI.", paramName);
        }

        if (!string.IsNullOrEmpty(uri.UserInfo))
        {
            throw new ArgumentException(
                "WebhookPublisherOptions.EndpointUri must not contain credentials.",
                paramName);
        }

        var isHttps = string.Equals(uri.Scheme, Uri.UriSchemeHttps, StringComparison.OrdinalIgnoreCase);
        var isHttpAllowed = AllowInsecureHttpForTesting
                            && string.Equals(uri.Scheme, Uri.UriSchemeHttp, StringComparison.OrdinalIgnoreCase);
        if (!isHttps
            && !isHttpAllowed)
        {
            throw new ArgumentException(
                $"WebhookPublisherOptions.EndpointUri '{uri}' must use the https scheme.",
                paramName);
        }

        if (AuthMode == WebhookAuthMode.HmacSha256
            && string.IsNullOrWhiteSpace(HmacSecret))
        {
            throw new ArgumentException(
                "WebhookPublisherOptions.HmacSecret is required when AuthMode is HmacSha256.",
                paramName);
        }

        if (AuthMode == WebhookAuthMode.EntraClientCredentials
            && (string.IsNullOrWhiteSpace(EntraTenantId)
                || string.IsNullOrWhiteSpace(EntraClientId)
                || string.IsNullOrWhiteSpace(EntraClientSecret)
                || string.IsNullOrWhiteSpace(EntraScope)))
        {
            throw new ArgumentException(
                "EntraTenantId, EntraClientId, EntraClientSecret, and EntraScope are required when AuthMode is EntraClientCredentials.",
                paramName);
        }

        return uri;
    }
}
