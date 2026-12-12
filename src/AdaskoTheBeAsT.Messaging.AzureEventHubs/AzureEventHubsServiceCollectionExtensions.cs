using System;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace AdaskoTheBeAsT.Messaging.AzureEventHubs;

public static class AzureEventHubsServiceCollectionExtensions
{
    public static IServiceCollection AddAzureEventHubsMessageSource(
        this IServiceCollection services,
        AzureEventHubsSourceOptions options)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(options);

        services.AddSingleton<IMessageSource>(_ => new AzureEventHubsMessageSource(options));
        return services;
    }

    public static IServiceCollection AddAzureEventHubsMessageSource(
        this IServiceCollection services,
        Action<AzureEventHubsSourceOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var options = new AzureEventHubsSourceOptions();
        configure(options);
        return services.AddAzureEventHubsMessageSource(options);
    }

    public static IServiceCollection AddAzureEventHubsMessagePublisher(
        this IServiceCollection services,
        AzureEventHubsPublisherOptions options)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(options);

        services.AddSingleton<IMessagePublisher>(_ => new AzureEventHubsMessagePublisher(options));
        return services;
    }

    public static IServiceCollection AddAzureEventHubsMessagePublisher(
        this IServiceCollection services,
        Action<AzureEventHubsPublisherOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var options = new AzureEventHubsPublisherOptions();
        configure(options);
        return services.AddAzureEventHubsMessagePublisher(options);
    }

    public static IServiceCollection AddMessagingAzureEventHubs(
        this IServiceCollection services,
        IConfiguration configuration,
        string sectionName = AzureEventHubsProvidersOptions.SectionName)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configuration);
        ArgumentException.ThrowIfNullOrWhiteSpace(sectionName);

        var options = new AzureEventHubsProvidersOptions();
        configuration.GetSection(sectionName).Bind(options);

        foreach (var source in options.EventHubsSources)
        {
            services.AddAzureEventHubsMessageSource(source);
        }

        foreach (var publisher in options.EventHubsPublishers)
        {
            services.AddAzureEventHubsMessagePublisher(publisher);
        }

        return services;
    }
}
