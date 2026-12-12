using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;

namespace AdaskoTheBeAsT.Messaging.Abstractions;

public interface IMessageSourceResolver
{
    IReadOnlyCollection<string> SourceNames { get; }

    bool TryGetSource(
        string? sourceName,
        [NotNullWhen(true)] out IMessageSource? source);

    IMessageSource GetRequiredSource(string? sourceName = null);
}
