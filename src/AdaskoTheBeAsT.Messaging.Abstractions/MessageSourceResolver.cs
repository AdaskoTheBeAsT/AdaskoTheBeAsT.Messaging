using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using Microsoft.Extensions.Options;

namespace AdaskoTheBeAsT.Messaging.Abstractions;

public sealed class MessageSourceResolver : IMessageSourceResolver
{
    private readonly Dictionary<string, IMessageSource> _sources;
    private readonly string? _defaultSourceName;

    public MessageSourceResolver(
        IEnumerable<IMessageSource> sources,
        IOptions<MessagingOptions>? options = null)
    {
        ArgumentNullException.ThrowIfNull(sources);

        _sources = [with(StringComparer.OrdinalIgnoreCase)];
        foreach (var source in sources)
        {
            ArgumentNullException.ThrowIfNull(source);
            if (string.IsNullOrWhiteSpace(source.SourceName))
            {
                throw new ArgumentException("Message source SourceName cannot be null or whitespace.", nameof(sources));
            }

            var normalizedName = source.SourceName.Trim();
            if (!_sources.TryAdd(normalizedName, source))
            {
                throw new InvalidOperationException(
                    $"Duplicate message source registration for SourceName '{normalizedName}'.");
            }
        }

        var configuredDefault = options?.Value.DefaultSourceName;
        _defaultSourceName = string.IsNullOrWhiteSpace(configuredDefault)
            ? null
            : configuredDefault.Trim();
    }

    public IReadOnlyCollection<string> SourceNames => _sources.Keys;

    public bool TryGetSource(
        string? sourceName,
        [NotNullWhen(true)] out IMessageSource? source)
    {
        if (!string.IsNullOrWhiteSpace(sourceName))
        {
            return _sources.TryGetValue(sourceName.Trim(), out source);
        }

        if (_defaultSourceName is not null)
        {
            return _sources.TryGetValue(_defaultSourceName, out source);
        }

        if (_sources.Count == 1)
        {
            source = _sources.Values.First();
            return true;
        }

        source = null;
        return false;
    }

    public IMessageSource GetRequiredSource(string? sourceName = null)
    {
        if (TryGetSource(sourceName, out var source))
        {
            return source;
        }

        var missingName = !string.IsNullOrWhiteSpace(sourceName)
            ? sourceName.Trim()
            : _defaultSourceName ?? "(default)";
        throw new MessageSourceNotFoundException(missingName);
    }
}
