using System;

namespace AdaskoTheBeAsT.Messaging.Abstractions;

public sealed class MessageSourceNotFoundException : MessagingException
{
    public MessageSourceNotFoundException()
        : base("The requested message source is not configured.")
    {
    }

    public MessageSourceNotFoundException(string sourceName)
        : base($"The requested message source '{sourceName}' is not configured.")
    {
        SourceName = sourceName;
    }

    public MessageSourceNotFoundException(
        string message,
        Exception innerException)
        : base(message, innerException)
    {
    }

    public string? SourceName { get; }
}
