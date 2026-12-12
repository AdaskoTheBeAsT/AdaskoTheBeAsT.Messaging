using System;
using System.Globalization;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;

namespace AdaskoTheBeAsT.Messaging.Webhook;

/// <summary>
/// Outbound SSRF-protection handler for webhook message delivery.
/// Validates scheme, blocks embedded userinfo, and rejects DNS resolutions that point to
/// loopback, RFC1918 private, link-local, or cloud instance metadata IP ranges unless explicitly allowed.
/// </summary>
public sealed class WebhookOutboundValidationHandler(
    bool allowPrivateNetworkTargets = false,
    bool allowInsecureHttpForTesting = false)
    : DelegatingHandler
{
    private readonly bool _allowPrivateNetworkTargets = allowPrivateNetworkTargets;
    private readonly bool _allowInsecureHttpForTesting = allowInsecureHttpForTesting;

#pragma warning disable S3776 // Comprehensive IPv4/IPv6 SSRF range checks are kept flat for clarity.
    public static bool IsBlockedIpAddress(IPAddress address)
    {
        ArgumentNullException.ThrowIfNull(address);

        if (address.IsIPv4MappedToIPv6)
        {
            address = address.MapToIPv4();
        }

        if (IPAddress.IsLoopback(address)
            || address.Equals(IPAddress.Any)
            || address.Equals(IPAddress.IPv6Any)
            || address.Equals(IPAddress.None)
            || address.Equals(IPAddress.Broadcast)
            || address.Equals(IPAddress.IPv6None))
        {
            return true;
        }

        if (address.AddressFamily == AddressFamily.InterNetwork)
        {
            Span<byte> bytes = stackalloc byte[4];
            if (!address.TryWriteBytes(bytes, out _))
            {
                return true;
            }

            return bytes[0] == 0
                   || bytes[0] == 10
                   || (bytes[0] == 100 && bytes[1] is >= 64 and <= 127)
                   || bytes[0] == 127
                   || (bytes[0] == 169 && bytes[1] == 254)
                   || (bytes[0] == 172 && bytes[1] is >= 16 and <= 31)
                   || (bytes[0] == 192 && bytes[1] == 168)
                   || bytes[0] >= 224;
        }

        if (address.AddressFamily == AddressFamily.InterNetworkV6)
        {
            if (address.IsIPv6LinkLocal
                || address.IsIPv6SiteLocal
                || address.IsIPv6Multicast
                || address.IsIPv6Teredo)
            {
                return true;
            }

            Span<byte> bytes = stackalloc byte[16];
            if (!address.TryWriteBytes(bytes, out _))
            {
                return true;
            }

            // fc00::/7 (Unique Local Addresses)
            return (bytes[0] & 0xFE) == 0xFC;
        }

        return true;
    }
#pragma warning restore S3776

    protected override async Task<HttpResponseMessage> SendAsync(
        HttpRequestMessage request,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (request.RequestUri is null
            || !request.RequestUri.IsAbsoluteUri)
        {
            throw new InvalidOperationException("Webhook outbound request URI must be an absolute URI.");
        }

        var uri = request.RequestUri;
        if (!string.IsNullOrEmpty(uri.UserInfo))
        {
            throw new InvalidOperationException("Webhook outbound request URI must not contain credentials.");
        }

        var isHttps = string.Equals(uri.Scheme, Uri.UriSchemeHttps, StringComparison.OrdinalIgnoreCase);
        var isHttpAllowed = _allowInsecureHttpForTesting
                            && string.Equals(uri.Scheme, Uri.UriSchemeHttp, StringComparison.OrdinalIgnoreCase);
        if (!isHttps
            && !isHttpAllowed)
        {
            throw new InvalidOperationException($"Webhook outbound URI '{uri}' must use the https scheme.");
        }

        if (!_allowPrivateNetworkTargets)
        {
            await ValidateHostAddressesAsync(uri.DnsSafeHost, cancellationToken).ConfigureAwait(false);
        }

        return await base.SendAsync(request, cancellationToken).ConfigureAwait(false);
    }

    private static async Task ValidateHostAddressesAsync(
        string host,
        CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(host))
        {
            throw new InvalidOperationException("Webhook outbound URI host is empty.");
        }

        if (IPAddress.TryParse(host, out var directIp))
        {
            if (IsBlockedIpAddress(directIp))
            {
                throw new InvalidOperationException(
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"Webhook target IP address '{directIp}' is blocked by SSRF policy."));
            }

            return;
        }

        var addresses = await Dns.GetHostAddressesAsync(host, cancellationToken).ConfigureAwait(false);
        if (addresses.Length == 0)
        {
            throw new InvalidOperationException($"Webhook host '{host}' did not resolve to any IP address.");
        }

        var blocked = addresses.FirstOrDefault(IsBlockedIpAddress);
        if (blocked is not null)
        {
            throw new InvalidOperationException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Webhook host '{host}' resolved to blocked IP address '{blocked}'."));
        }
    }
}
