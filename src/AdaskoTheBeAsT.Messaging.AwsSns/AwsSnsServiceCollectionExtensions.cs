using System;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace AdaskoTheBeAsT.Messaging.AwsSns;

public static class AwsSnsServiceCollectionExtensions
{
    public static IServiceCollection AddAwsSnsMessagePublisher(
        this IServiceCollection services,
        AwsSnsPublisherOptions options)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(options);

        services.AddSingleton<IMessagePublisher>(_ => new AwsSnsMessagePublisher(options));
        return services;
    }

    public static IServiceCollection AddAwsSnsMessagePublisher(
        this IServiceCollection services,
        Action<AwsSnsPublisherOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var options = new AwsSnsPublisherOptions();
        configure(options);
        return services.AddAwsSnsMessagePublisher(options);
    }

    public static IServiceCollection AddMessagingAwsSns(
        this IServiceCollection services,
        IConfiguration configuration,
        string sectionName = AwsSnsProvidersOptions.SectionName)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configuration);
        ArgumentException.ThrowIfNullOrWhiteSpace(sectionName);

        var options = new AwsSnsProvidersOptions();
        configuration.GetSection(sectionName).Bind(options);

        foreach (var publisher in options.SnsPublishers)
        {
            services.AddAwsSnsMessagePublisher(publisher);
        }

        return services;
    }
}
