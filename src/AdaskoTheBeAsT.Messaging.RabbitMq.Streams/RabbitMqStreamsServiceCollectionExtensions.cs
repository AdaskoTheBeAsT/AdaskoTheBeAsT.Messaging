using System;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace AdaskoTheBeAsT.Messaging.RabbitMq.Streams;

public static class RabbitMqStreamsServiceCollectionExtensions
{
    public static IServiceCollection AddRabbitMqStreamsMessageSource(
        this IServiceCollection services,
        RabbitMqStreamsSourceOptions options)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(options);

        services.AddSingleton<IMessageSource>(_ => new RabbitMqStreamsMessageSource(options));
        return services;
    }

    public static IServiceCollection AddRabbitMqStreamsMessageSource(
        this IServiceCollection services,
        Action<RabbitMqStreamsSourceOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var options = new RabbitMqStreamsSourceOptions();
        configure(options);
        return services.AddRabbitMqStreamsMessageSource(options);
    }

    public static IServiceCollection AddRabbitMqStreamsMessagePublisher(
        this IServiceCollection services,
        RabbitMqStreamsPublisherOptions options)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(options);

        services.AddSingleton<IMessagePublisher>(_ => new RabbitMqStreamsMessagePublisher(options));
        return services;
    }

    public static IServiceCollection AddRabbitMqStreamsMessagePublisher(
        this IServiceCollection services,
        Action<RabbitMqStreamsPublisherOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var options = new RabbitMqStreamsPublisherOptions();
        configure(options);
        return services.AddRabbitMqStreamsMessagePublisher(options);
    }

    public static IServiceCollection AddMessagingRabbitMqStreams(
        this IServiceCollection services,
        IConfiguration configuration,
        string sectionName = RabbitMqStreamsProvidersOptions.SectionName)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configuration);
        ArgumentException.ThrowIfNullOrWhiteSpace(sectionName);

        var options = new RabbitMqStreamsProvidersOptions();
        configuration.GetSection(sectionName).Bind(options);

        foreach (var source in options.Sources)
        {
            services.AddRabbitMqStreamsMessageSource(source);
        }

        foreach (var publisher in options.Publishers)
        {
            services.AddRabbitMqStreamsMessagePublisher(publisher);
        }

        return services;
    }
}
