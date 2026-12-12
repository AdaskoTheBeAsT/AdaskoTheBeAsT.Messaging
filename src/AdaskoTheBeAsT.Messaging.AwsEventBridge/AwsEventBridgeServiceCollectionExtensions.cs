using System;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace AdaskoTheBeAsT.Messaging.AwsEventBridge;

public static class AwsEventBridgeServiceCollectionExtensions
{
    public static IServiceCollection AddAwsEventBridgeMessagePublisher(
        this IServiceCollection services,
        AwsEventBridgePublisherOptions options)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(options);

        services.AddSingleton<IMessagePublisher>(_ => new AwsEventBridgeMessagePublisher(options));
        return services;
    }

    public static IServiceCollection AddAwsEventBridgeMessagePublisher(
        this IServiceCollection services,
        Action<AwsEventBridgePublisherOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var options = new AwsEventBridgePublisherOptions();
        configure(options);
        return services.AddAwsEventBridgeMessagePublisher(options);
    }

    public static IServiceCollection AddMessagingAwsEventBridge(
        this IServiceCollection services,
        IConfiguration configuration,
        string sectionName = AwsEventBridgeProvidersOptions.SectionName)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configuration);
        ArgumentException.ThrowIfNullOrWhiteSpace(sectionName);

        var options = new AwsEventBridgeProvidersOptions();
        configuration.GetSection(sectionName).Bind(options);

        foreach (var publisher in options.EventBridgePublishers)
        {
            services.AddAwsEventBridgeMessagePublisher(publisher);
        }

        return services;
    }
}
