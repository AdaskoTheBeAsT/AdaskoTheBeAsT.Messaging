using System;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace AdaskoTheBeAsT.Messaging.AzureStorageQueue;

public static class AzureStorageQueueServiceCollectionExtensions
{
    public static IServiceCollection AddAzureStorageQueueMessageSource(
        this IServiceCollection services,
        AzureStorageQueueSourceOptions options)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(options);

        services.AddSingleton<IMessageSource>(_ => new AzureStorageQueueMessageSource(options));
        return services;
    }

    public static IServiceCollection AddAzureStorageQueueMessageSource(
        this IServiceCollection services,
        Action<AzureStorageQueueSourceOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var options = new AzureStorageQueueSourceOptions();
        configure(options);
        return services.AddAzureStorageQueueMessageSource(options);
    }

    public static IServiceCollection AddAzureStorageQueueMessagePublisher(
        this IServiceCollection services,
        AzureStorageQueuePublisherOptions options)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(options);

        services.AddSingleton<IMessagePublisher>(_ => new AzureStorageQueueMessagePublisher(options));
        return services;
    }

    public static IServiceCollection AddAzureStorageQueueMessagePublisher(
        this IServiceCollection services,
        Action<AzureStorageQueuePublisherOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var options = new AzureStorageQueuePublisherOptions();
        configure(options);
        return services.AddAzureStorageQueueMessagePublisher(options);
    }

    public static IServiceCollection AddMessagingAzureStorageQueue(
        this IServiceCollection services,
        IConfiguration configuration,
        string sectionName = AzureStorageQueueProvidersOptions.SectionName)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configuration);
        ArgumentException.ThrowIfNullOrWhiteSpace(sectionName);

        var options = new AzureStorageQueueProvidersOptions();
        configuration.GetSection(sectionName).Bind(options);

        foreach (var source in options.StorageQueueSources)
        {
            services.AddAzureStorageQueueMessageSource(source);
        }

        foreach (var publisher in options.StorageQueuePublishers)
        {
            services.AddAzureStorageQueueMessagePublisher(publisher);
        }

        return services;
    }
}
