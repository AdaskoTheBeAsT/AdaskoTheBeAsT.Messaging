using System;
using System.Net.Http;
using AdaskoTheBeAsT.Messaging.Abstractions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace AdaskoTheBeAsT.Messaging.Webhook;

public static class WebhookServiceCollectionExtensions
{
    public static IServiceCollection AddWebhookMessagePublisher(
        this IServiceCollection services,
        WebhookPublisherOptions options)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(options);

        return RegisterWebhookPublisher(services, options);
    }

    public static IServiceCollection AddWebhookMessagePublisher(
        this IServiceCollection services,
        Action<WebhookPublisherOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var options = new WebhookPublisherOptions();
        configure(options);
        return RegisterWebhookPublisher(services, options);
    }

    public static IServiceCollection AddMessagingWebhook(
        this IServiceCollection services,
        IConfiguration configuration,
        string sectionName = WebhookProvidersOptions.SectionName)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configuration);
        ArgumentException.ThrowIfNullOrWhiteSpace(sectionName);

        var providers = new WebhookProvidersOptions();
        configuration.GetSection(sectionName).Bind(providers);

        foreach (var publisher in providers.Publishers)
        {
            RegisterWebhookPublisher(services, publisher);
        }

        return services;
    }

    private static IServiceCollection RegisterWebhookPublisher(
        IServiceCollection services,
        WebhookPublisherOptions options)
    {
        options.ValidateAndGetEndpointUri();
        var clientName = $"Messaging.Webhook.{options.PublisherName.Trim()}";
        var timeoutSeconds = Math.Clamp(options.TimeoutSeconds, 1, 120);

        services
            .AddHttpClient(
                clientName,
                client =>
                {
                    client.Timeout = TimeSpan.FromSeconds(timeoutSeconds);
                })
            .ConfigurePrimaryHttpMessageHandler(() => new SocketsHttpHandler
            {
                AllowAutoRedirect = false,
                PooledConnectionLifetime = TimeSpan.FromMinutes(2),
            })
            .AddHttpMessageHandler(() => new WebhookOutboundValidationHandler(
                options.AllowPrivateNetworkTargets,
                options.AllowInsecureHttpForTesting))
            .AddStandardResilienceHandler();

        services.AddSingleton<IMessagePublisher>(sp => new WebhookMessagePublisher(
            options,
            sp.GetRequiredService<IHttpClientFactory>(),
            clientName,
            sp.GetService<TimeProvider>()));

        return services;
    }
}
