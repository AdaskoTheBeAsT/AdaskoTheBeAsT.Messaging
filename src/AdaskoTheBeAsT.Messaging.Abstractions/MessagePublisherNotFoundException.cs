using System;

namespace AdaskoTheBeAsT.Messaging.Abstractions;

public sealed class MessagePublisherNotFoundException : MessagingException
{
    public MessagePublisherNotFoundException()
        : base("The requested message publisher is not configured.")
    {
    }

    public MessagePublisherNotFoundException(string publisherName)
        : base($"The requested message publisher '{publisherName}' is not configured.")
    {
        PublisherName = publisherName;
    }

    public MessagePublisherNotFoundException(
        string message,
        Exception innerException)
        : base(message, innerException)
    {
    }

    public string? PublisherName { get; }
}
