using System;

namespace AdaskoTheBeAsT.Messaging.Abstractions;

public sealed class TransientBrokerException : MessagingException
{
    public TransientBrokerException()
        : base("The messaging broker encountered a transient failure.")
    {
    }

    public TransientBrokerException(string message)
        : base(message)
    {
    }

    public TransientBrokerException(
        string message,
        Exception innerException)
        : base(message, innerException)
    {
    }

    public TransientBrokerException(
        string brokerName,
        string message,
        Exception? innerException = null)
        : base(message, innerException!)
    {
        BrokerName = brokerName;
    }

    public string? BrokerName { get; }
}
