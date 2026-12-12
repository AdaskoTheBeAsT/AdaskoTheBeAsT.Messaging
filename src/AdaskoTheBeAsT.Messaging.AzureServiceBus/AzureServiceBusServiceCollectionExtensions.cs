using System;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace AdaskoTheBeAsT.Messaging.AzureServiceBus;

public static class AzureServiceBusServiceCollectionExtensions
{
    public static IServiceCollection AddAzureServiceBusMessageSource(
        this IServiceCollection services,
        AzureServiceBusSourceOptions options)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(options);

        services.AddSingleton<IMessageSource>(_ => new AzureServiceBusMessageSource(options));
        return services;
    }

    public static IServiceCollection AddAzureServiceBusMessageSource(
        this IServiceCollection services,
        Action<AzureServiceBusSourceOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var options = new AzureServiceBusSourceOptions();
        configure(options);
        return services.AddAzureServiceBusMessageSource(options);
    }

    public static IServiceCollection AddAzureServiceBusMessagePublisher(
        this IServiceCollection services,
        AzureServiceBusPublisherOptions options)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(options);

        services.AddSingleton<IMessagePublisher>(_ => new AzureServiceBusMessagePublisher(options));
        return services;
    }

    public static IServiceCollection AddAzureServiceBusMessagePublisher(
        this IServiceCollection services,
        Action<AzureServiceBusPublisherOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var options = new AzureServiceBusPublisherOptions();
        configure(options);
        return services.AddAzureServiceBusMessagePublisher(options);
    }

    public static IServiceCollection AddMessagingAzureServiceBus(
        this IServiceCollection services,
        IConfiguration configuration,
        string sectionName = AzureServiceBusProvidersOptions.SectionName)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configuration);
        ArgumentException.ThrowIfNullOrWhiteSpace(sectionName);

        var options = new AzureServiceBusProvidersOptions();
        configuration.GetSection(sectionName).Bind(options);

        foreach (var source in options.ServiceBusSources)
        {
            services.AddAzureServiceBusMessageSource(source);
        }

        foreach (var publisher in options.ServiceBusPublishers)
        {
            services.AddAzureServiceBusMessagePublisher(publisher);
        }

        return services;
    }
}
