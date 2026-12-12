using System;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace AdaskoTheBeAsT.Messaging.Abstractions;

public static class MessagingAbstractionsServiceCollectionExtensions
{
    public static IServiceCollection AddMessagingAbstractions(
        this IServiceCollection services,
        Action<MessagingOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        var optionsBuilder = services.AddOptions<MessagingOptions>();
        if (configure is not null)
        {
            optionsBuilder.Configure(configure);
        }

        services.TryAddSingleton<IMessageSourceResolver, MessageSourceResolver>();
        services.TryAddSingleton<IMessagePublisherResolver, MessagePublisherResolver>();
        return services;
    }
}
