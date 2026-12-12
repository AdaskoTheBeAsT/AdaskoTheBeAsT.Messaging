using System;
using System.Diagnostics.CodeAnalysis;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

namespace AdaskoTheBeAsT.Messaging.Abstractions;

/// <summary>
/// NativeAOT-safe JSON serialization and deserialization helpers using source-generated <see cref="JsonTypeInfo{T}"/>.
/// </summary>
public static class JsonMessageSerializer
{
    public static string Serialize<T>(
        T value,
        JsonTypeInfo<T> jsonTypeInfo)
    {
        ArgumentNullException.ThrowIfNull(value);
        ArgumentNullException.ThrowIfNull(jsonTypeInfo);

        return JsonSerializer.Serialize(value, jsonTypeInfo);
    }

    public static byte[] SerializeToUtf8Bytes<T>(
        T value,
        JsonTypeInfo<T> jsonTypeInfo)
    {
        ArgumentNullException.ThrowIfNull(value);
        ArgumentNullException.ThrowIfNull(jsonTypeInfo);

        return JsonSerializer.SerializeToUtf8Bytes(value, jsonTypeInfo);
    }

    public static bool TryDeserialize<T>(
        string payloadJson,
        JsonTypeInfo<T> jsonTypeInfo,
        [NotNullWhen(true)] out T? value,
        out string? errorReason)
    {
        ArgumentNullException.ThrowIfNull(jsonTypeInfo);

        if (string.IsNullOrWhiteSpace(payloadJson))
        {
            value = default;
            errorReason = "Message JSON payload is empty.";
            return false;
        }

        try
        {
            var parsed = JsonSerializer.Deserialize(payloadJson, jsonTypeInfo);
            if (parsed is null)
            {
                value = default;
                errorReason = "Message JSON deserialized to null.";
                return false;
            }

            value = parsed;
            errorReason = null;
            return true;
        }
        catch (JsonException ex)
        {
            value = default;
            errorReason = $"Invalid message JSON: {ex.Message}";
            return false;
        }
    }

    public static bool TryDeserialize<T>(
        ReadOnlySpan<byte> utf8Payload,
        JsonTypeInfo<T> jsonTypeInfo,
        [NotNullWhen(true)] out T? value,
        out string? errorReason)
    {
        ArgumentNullException.ThrowIfNull(jsonTypeInfo);

        if (utf8Payload.IsEmpty)
        {
            value = default;
            errorReason = "Message JSON payload is empty.";
            return false;
        }

        try
        {
            var parsed = JsonSerializer.Deserialize(utf8Payload, jsonTypeInfo);
            if (parsed is null)
            {
                value = default;
                errorReason = "Message JSON deserialized to null.";
                return false;
            }

            value = parsed;
            errorReason = null;
            return true;
        }
        catch (JsonException ex)
        {
            value = default;
            errorReason = $"Invalid message JSON: {ex.Message}";
            return false;
        }
    }
}
