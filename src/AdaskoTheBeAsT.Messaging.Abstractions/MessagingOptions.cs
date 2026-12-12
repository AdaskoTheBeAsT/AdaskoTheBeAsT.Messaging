namespace AdaskoTheBeAsT.Messaging.Abstractions;

public sealed class MessagingOptions
{
    public const string SectionName = nameof(Messaging);

    public string? DefaultSourceName { get; set; }

    public string? DefaultPublisherName { get; set; }
}
