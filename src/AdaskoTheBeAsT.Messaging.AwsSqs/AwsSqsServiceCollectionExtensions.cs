using System;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace AdaskoTheBeAsT.Messaging.AwsSqs;

public static class AwsSqsServiceCollectionExtensions
{
    public static IServiceCollection AddAwsSqsMessageSource(
        this IServiceCollection services,
        AwsSqsSourceOptions options)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(options);

        services.AddSingleton<IMessageSource>(_ => new AwsSqsMessageSource(options));
        return services;
    }

    public static IServiceCollection AddAwsSqsMessageSource(
        this IServiceCollection services,
        Action<AwsSqsSourceOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var options = new AwsSqsSourceOptions();
        configure(options);
        return services.AddAwsSqsMessageSource(options);
    }

    public static IServiceCollection AddAwsSqsMessagePublisher(
        this IServiceCollection services,
        AwsSqsPublisherOptions options)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(options);

        services.AddSingleton<IMessagePublisher>(_ => new AwsSqsMessagePublisher(options));
        return services;
    }

    public static IServiceCollection AddAwsSqsMessagePublisher(
        this IServiceCollection services,
        Action<AwsSqsPublisherOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var options = new AwsSqsPublisherOptions();
        configure(options);
        return services.AddAwsSqsMessagePublisher(options);
    }

    public static IServiceCollection AddMessagingAwsSqs(
        this IServiceCollection services,
        IConfiguration configuration,
        string sectionName = AwsSqsProvidersOptions.SectionName)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configuration);
        ArgumentException.ThrowIfNullOrWhiteSpace(sectionName);

        var options = new AwsSqsProvidersOptions();
        configuration.GetSection(sectionName).Bind(options);

        foreach (var source in options.SqsSources)
        {
            services.AddAwsSqsMessageSource(source);
        }

        foreach (var publisher in options.SqsPublishers)
        {
            services.AddAwsSqsMessagePublisher(publisher);
        }

        return services;
    }
}
