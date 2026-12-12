using System;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace AdaskoTheBeAsT.Messaging.RabbitMq;

public static class RabbitMqServiceCollectionExtensions
{
    public static IServiceCollection AddRabbitMqMessageSource(
        this IServiceCollection services,
        RabbitMqSourceOptions options)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(options);

        services.AddSingleton<IMessageSource>(_ => new RabbitMqMessageSource(options));
        return services;
    }

    public static IServiceCollection AddRabbitMqMessageSource(
        this IServiceCollection services,
        Action<RabbitMqSourceOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var options = new RabbitMqSourceOptions();
        configure(options);
        return services.AddRabbitMqMessageSource(options);
    }

    public static IServiceCollection AddRabbitMqMessagePublisher(
        this IServiceCollection services,
        RabbitMqPublisherOptions options)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(options);

        services.AddSingleton<IMessagePublisher>(_ => new RabbitMqMessagePublisher(options));
        return services;
    }

    public static IServiceCollection AddRabbitMqMessagePublisher(
        this IServiceCollection services,
        Action<RabbitMqPublisherOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var options = new RabbitMqPublisherOptions();
        configure(options);
        return services.AddRabbitMqMessagePublisher(options);
    }

    public static IServiceCollection AddMessagingRabbitMq(
        this IServiceCollection services,
        IConfiguration configuration,
        string sectionName = RabbitMqProvidersOptions.SectionName)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configuration);
        ArgumentException.ThrowIfNullOrWhiteSpace(sectionName);

        var options = new RabbitMqProvidersOptions();
        configuration.GetSection(sectionName).Bind(options);

        foreach (var source in options.Sources)
        {
            services.AddRabbitMqMessageSource(source);
        }

        foreach (var publisher in options.Publishers)
        {
            services.AddRabbitMqMessagePublisher(publisher);
        }

        return services;
    }
}
