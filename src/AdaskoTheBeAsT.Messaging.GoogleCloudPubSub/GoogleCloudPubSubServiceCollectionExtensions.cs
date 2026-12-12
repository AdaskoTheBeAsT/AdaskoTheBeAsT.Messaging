using System;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace AdaskoTheBeAsT.Messaging.GoogleCloudPubSub;

public static class GoogleCloudPubSubServiceCollectionExtensions
{
    public static IServiceCollection AddGoogleCloudPubSubMessageSource(
        this IServiceCollection services,
        GoogleCloudPubSubSourceOptions options)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(options);

        services.AddSingleton<IMessageSource>(_ => new GoogleCloudPubSubMessageSource(options));
        return services;
    }

    public static IServiceCollection AddGoogleCloudPubSubMessageSource(
        this IServiceCollection services,
        Action<GoogleCloudPubSubSourceOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var options = new GoogleCloudPubSubSourceOptions();
        configure(options);
        return services.AddGoogleCloudPubSubMessageSource(options);
    }

    public static IServiceCollection AddGoogleCloudPubSubMessagePublisher(
        this IServiceCollection services,
        GoogleCloudPubSubPublisherOptions options)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(options);

        services.AddSingleton<IMessagePublisher>(_ => new GoogleCloudPubSubMessagePublisher(options));
        return services;
    }

    public static IServiceCollection AddGoogleCloudPubSubMessagePublisher(
        this IServiceCollection services,
        Action<GoogleCloudPubSubPublisherOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var options = new GoogleCloudPubSubPublisherOptions();
        configure(options);
        return services.AddGoogleCloudPubSubMessagePublisher(options);
    }

    public static IServiceCollection AddMessagingGoogleCloudPubSub(
        this IServiceCollection services,
        IConfiguration configuration,
        string sectionName = GoogleCloudPubSubProvidersOptions.SectionName)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configuration);
        ArgumentException.ThrowIfNullOrWhiteSpace(sectionName);

        var options = new GoogleCloudPubSubProvidersOptions();
        configuration.GetSection(sectionName).Bind(options);

        foreach (var source in options.PubSubSources)
        {
            services.AddGoogleCloudPubSubMessageSource(source);
        }

        foreach (var publisher in options.PubSubPublishers)
        {
            services.AddGoogleCloudPubSubMessagePublisher(publisher);
        }

        return services;
    }
}
