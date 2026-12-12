using System;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;

namespace AdaskoTheBeAsT.Messaging.Webhook;

public static class WebhookHmacSigner
{
    public const string DefaultTimestampHeaderName = "X-Messaging-Timestamp";

    public const string DefaultSignatureHeaderName = "X-Messaging-Signature-256";

    public static (string Timestamp, string Signature) Sign(
        string secret,
        string payload,
        DateTimeOffset timestampUtc)
    {
        ArgumentException.ThrowIfNullOrEmpty(secret);
        ArgumentNullException.ThrowIfNull(payload);

        var payloadBytes = Encoding.UTF8.GetBytes(payload);
        return Sign(secret, payloadBytes, timestampUtc);
    }

    public static (string Timestamp, string Signature) Sign(
        string secret,
        ReadOnlySpan<byte> payload,
        DateTimeOffset timestampUtc)
    {
        ArgumentException.ThrowIfNullOrEmpty(secret);

        var timestamp = timestampUtc.ToUnixTimeSeconds().ToString(CultureInfo.InvariantCulture);
        var signature = ComputeSignature(secret, timestamp, payload);
        return (timestamp, signature);
    }

    public static bool Verify(
        string secret,
        string timestamp,
        string payload,
        string providedSignature)
    {
        if (payload is null)
        {
            return false;
        }

        return Verify(secret, timestamp, Encoding.UTF8.GetBytes(payload), providedSignature);
    }

    public static bool Verify(
        string secret,
        string timestamp,
        ReadOnlySpan<byte> payload,
        string providedSignature)
    {
        if (string.IsNullOrEmpty(secret)
            || string.IsNullOrWhiteSpace(timestamp)
            || string.IsNullOrWhiteSpace(providedSignature))
        {
            return false;
        }

        var expected = ComputeSignature(secret, timestamp.Trim(), payload);
        var expectedBytes = Encoding.UTF8.GetBytes(expected);
        var providedBytes = Encoding.UTF8.GetBytes(providedSignature.Trim());
        return expectedBytes.Length == providedBytes.Length
               && CryptographicOperations.FixedTimeEquals(expectedBytes, providedBytes);
    }

    private static string ComputeSignature(
        string secret,
        string timestamp,
        ReadOnlySpan<byte> payload)
    {
        var keyBytes = Encoding.UTF8.GetBytes(secret);
        var prefixBytes = Encoding.UTF8.GetBytes($"{timestamp}.");
        var data = new byte[prefixBytes.Length + payload.Length];
        prefixBytes.CopyTo(data, 0);
        payload.CopyTo(data.AsSpan(prefixBytes.Length));
        var hash = HMACSHA256.HashData(keyBytes, data);
        return $"sha256={Convert.ToHexStringLower(hash)}";
    }
}
