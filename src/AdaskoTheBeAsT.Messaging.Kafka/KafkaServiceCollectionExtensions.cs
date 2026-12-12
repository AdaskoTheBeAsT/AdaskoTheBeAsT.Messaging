using System;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace AdaskoTheBeAsT.Messaging.Kafka;

public static class KafkaServiceCollectionExtensions
{
    public static IServiceCollection AddKafkaMessageSource(
        this IServiceCollection services,
        KafkaSourceOptions options)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(options);

        services.AddSingleton<IMessageSource>(_ => new KafkaMessageSource(options));
        return services;
    }

    public static IServiceCollection AddKafkaMessageSource(
        this IServiceCollection services,
        Action<KafkaSourceOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var options = new KafkaSourceOptions();
        configure(options);
        return services.AddKafkaMessageSource(options);
    }

    public static IServiceCollection AddKafkaMessagePublisher(
        this IServiceCollection services,
        KafkaPublisherOptions options)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(options);

        services.AddSingleton<IMessagePublisher>(_ => new KafkaMessagePublisher(options));
        return services;
    }

    public static IServiceCollection AddKafkaMessagePublisher(
        this IServiceCollection services,
        Action<KafkaPublisherOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var options = new KafkaPublisherOptions();
        configure(options);
        return services.AddKafkaMessagePublisher(options);
    }

    public static IServiceCollection AddMessagingKafka(
        this IServiceCollection services,
        IConfiguration configuration,
        string sectionName = KafkaProvidersOptions.SectionName)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configuration);
        ArgumentException.ThrowIfNullOrWhiteSpace(sectionName);

        var options = new KafkaProvidersOptions();
        configuration.GetSection(sectionName).Bind(options);

        foreach (var source in options.Sources)
        {
            services.AddKafkaMessageSource(source);
        }

        foreach (var publisher in options.Publishers)
        {
            services.AddKafkaMessagePublisher(publisher);
        }

        return services;
    }
}
