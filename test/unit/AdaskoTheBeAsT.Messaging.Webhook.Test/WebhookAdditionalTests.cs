using System;
using System.Collections.Generic;
using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using AwesomeAssertions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Moq;
using Xunit;

namespace AdaskoTheBeAsT.Messaging.Webhook.Test;

public sealed class WebhookAdditionalTests
{
    [Fact]
    public void OptionsHmacEdgeCasesAndExtendedSsrfIpChecks()
    {
        WebhookProvidersOptions.SectionName.Should().Be("Messaging:Webhook");
        var providerOpts = new WebhookProvidersOptions();
        providerOpts.Publishers.Should().BeEmpty();

        var missingName = () => new WebhookPublisherOptions
        {
            EndpointUri = "https://example.com/hook",
            AuthMode = WebhookAuthMode.None,
        }.ValidateAndGetEndpointUri();
        missingName.Should().Throw<ArgumentException>();

        var relativeUri = () => new WebhookPublisherOptions
        {
            PublisherName = "wh",
            EndpointUri = "/relative",
            AuthMode = WebhookAuthMode.None,
        }.ValidateAndGetEndpointUri();
        relativeUri.Should().Throw<ArgumentException>();

        var httpAllowed = new WebhookPublisherOptions
        {
            PublisherName = "wh",
            EndpointUri = "http://example.com/hook",
            AuthMode = WebhookAuthMode.None,
            AllowInsecureHttpForTesting = true,
        }.ValidateAndGetEndpointUri();
        httpAllowed.Scheme.Should().Be("http");

        var entraValid = new WebhookPublisherOptions
        {
            PublisherName = "wh-entra",
            EndpointUri = "https://example.com/hook",
            AuthMode = WebhookAuthMode.EntraClientCredentials,
            EntraTenantId = "tenant-1",
            EntraClientId = "client-1",
            EntraClientSecret = "secret-1",
            EntraScope = "api://target/.default",
        }.ValidateAndGetEndpointUri();
        entraValid.Scheme.Should().Be("https");

        // HMAC signer edge cases
        WebhookHmacSigner.Verify("secret", "123", payload: (string)null!, "sha256=abc").Should().BeFalse();
        WebhookHmacSigner.Verify(string.Empty, "123", "body", "sha256=abc").Should().BeFalse();
        WebhookHmacSigner.Verify("secret", " ", "body", "sha256=abc").Should().BeFalse();
        WebhookHmacSigner.Verify("secret", "123", "body", " ").Should().BeFalse();
        WebhookHmacSigner.Verify("secret", "123", "body", "short").Should().BeFalse();

        // Extended SSRF IP range checks
        WebhookOutboundValidationHandler.IsBlockedIpAddress(IPAddress.Any).Should().BeTrue();
        WebhookOutboundValidationHandler.IsBlockedIpAddress(IPAddress.IPv6Any).Should().BeTrue();
        WebhookOutboundValidationHandler.IsBlockedIpAddress(IPAddress.None).Should().BeTrue();
        WebhookOutboundValidationHandler.IsBlockedIpAddress(IPAddress.Broadcast).Should().BeTrue();
        WebhookOutboundValidationHandler.IsBlockedIpAddress(IPAddress.IPv6None).Should().BeTrue();
        WebhookOutboundValidationHandler.IsBlockedIpAddress(IPAddress.Parse("0.1.2.3")).Should().BeTrue();
        WebhookOutboundValidationHandler.IsBlockedIpAddress(IPAddress.Parse("224.0.0.1")).Should().BeTrue();
        WebhookOutboundValidationHandler.IsBlockedIpAddress(IPAddress.Parse("ff02::1")).Should().BeTrue();
        WebhookOutboundValidationHandler.IsBlockedIpAddress(IPAddress.Parse("fec0::1")).Should().BeTrue();
        WebhookOutboundValidationHandler.IsBlockedIpAddress(IPAddress.Parse("2001:0000:4136:e378::1"))
            .Should()
            .BeTrue();
        WebhookOutboundValidationHandler.IsBlockedIpAddress(IPAddress.Parse("fd12:3456::1")).Should().BeTrue();
        WebhookOutboundValidationHandler.IsBlockedIpAddress(IPAddress.Parse("8.8.8.8")).Should().BeFalse();
    }

    [Fact]
    public async Task OutboundValidationHandlerEnforcesSchemeCredentialsAndSsrfPolicyAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        using var inner = new DelegateHttpMessageHandler(_ => new HttpResponseMessage(HttpStatusCode.OK));
        using var strictHandler = new WebhookOutboundValidationHandler(
            allowPrivateNetworkTargets: false,
            allowInsecureHttpForTesting: false)
        {
            InnerHandler = inner,
        };
        using var strictInvoker = new HttpMessageInvoker(strictHandler);

        using var relReq = new HttpRequestMessage(HttpMethod.Post, new Uri("/relative", UriKind.Relative));
        var relAct = async () => await strictInvoker.SendAsync(relReq, ct);
        await relAct.Should().ThrowAsync<InvalidOperationException>();

        using var credsReq = new HttpRequestMessage(HttpMethod.Post, "https://user:pass@93.184.216.34/hook");
        var credsAct = async () => await strictInvoker.SendAsync(credsReq, ct);
        await credsAct.Should().ThrowAsync<InvalidOperationException>();

        using var httpReq = new HttpRequestMessage(HttpMethod.Post, "http://93.184.216.34/hook");
        var httpAct = async () => await strictInvoker.SendAsync(httpReq, ct);
        await httpAct.Should().ThrowAsync<InvalidOperationException>();

        using var privateIpReq = new HttpRequestMessage(HttpMethod.Post, "https://127.0.0.1/hook");
        var privateIpAct = async () => await strictInvoker.SendAsync(privateIpReq, ct);
        await privateIpAct.Should().ThrowAsync<InvalidOperationException>();

        using var localhostReq = new HttpRequestMessage(HttpMethod.Post, "https://localhost/hook");
        var localhostAct = async () => await strictInvoker.SendAsync(localhostReq, ct);
        await localhostAct.Should().ThrowAsync<InvalidOperationException>();

        using var publicIpReq = new HttpRequestMessage(HttpMethod.Post, "https://93.184.216.34/hook");
        using var publicRes = await strictInvoker.SendAsync(publicIpReq, ct);
        publicRes.StatusCode.Should().Be(HttpStatusCode.OK);

        using var permissiveInner = new DelegateHttpMessageHandler(_ => new HttpResponseMessage(HttpStatusCode.OK));
        using var permissiveHandler = new WebhookOutboundValidationHandler(
            allowPrivateNetworkTargets: true,
            allowInsecureHttpForTesting: true)
        {
            InnerHandler = permissiveInner,
        };
        using var permissiveInvoker = new HttpMessageInvoker(permissiveHandler);

        using var localHttpReq = new HttpRequestMessage(HttpMethod.Post, "http://127.0.0.1/hook");
        using var localRes = await permissiveInvoker.SendAsync(localHttpReq, ct);
        localRes.StatusCode.Should().Be(HttpStatusCode.OK);
    }

    [Fact]
    public async Task PublisherCoversNoneEntraContentTypeFallbackTimeoutsAndHttpErrorsAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        HttpRequestMessage? lastReq = null;
        Func<HttpRequestMessage, HttpResponseMessage> responder = req =>
        {
            lastReq = req;
            return new HttpResponseMessage(HttpStatusCode.OK);
        };

        using var handler = new DelegateHttpMessageHandler(req => responder(req));
#pragma warning disable IDISP014 // Unit test uses a per-test HttpClient backed by an in-memory delegate handler.
        using var httpClient = new HttpClient(handler);
#pragma warning restore IDISP014
        var factory = new Mock<IHttpClientFactory>(MockBehavior.Strict);
        factory.Setup(f => f.CreateClient("wh")).Returns(httpClient);

        var nonePub = new WebhookMessagePublisher(
            new WebhookPublisherOptions
            {
                PublisherName = " wh-none ",
                EndpointUri = "https://hooks.example.com/none",
                AuthMode = WebhookAuthMode.None,
                TimestampHeaderName = " ",
                SignatureHeaderName = " ",
                MessageIdHeaderName = " ",
                CorrelationIdHeaderName = " ",
                SubjectHeaderName = " ",
            },
            factory.Object,
            "wh");
        nonePub.PublisherName.Should().Be("wh-none");

        var msg = OutboundMessage.FromUtf8String(
            "payload",
            contentType: "invalid content type",
            traceState: "ts=1",
            headers: new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                [MessagingHeaderNames.ContentType] = "text/plain",
                ["X-Custom"] = "ok",
            });
        await nonePub.PublishAsync(msg, ct);
        lastReq!.Content!.Headers.ContentType!.MediaType.Should().Be("application/json");
        lastReq.Headers.Contains(MessagingHeaderNames.TraceState).Should().BeTrue();
        lastReq.Headers.Contains("X-Custom").Should().BeTrue();

        // Entra constructor builds confidential client cleanly
        var entraPub = new WebhookMessagePublisher(
            new WebhookPublisherOptions
            {
                PublisherName = "wh-entra",
                EndpointUri = "https://hooks.example.com/entra",
                AuthMode = WebhookAuthMode.EntraClientCredentials,
                EntraTenantId = "11111111-1111-1111-1111-111111111111",
                EntraClientId = "22222222-2222-2222-2222-222222222222",
                EntraClientSecret = "secret",
                EntraScope = "api://target/.default",
            },
            factory.Object,
            "wh");
        entraPub.PublisherName.Should().Be("wh-entra");

        // HttpRequestException is wrapped in TransientBrokerException
        responder = _ => throw new HttpRequestException("conn reset");
        var reqExAct = async () => await nonePub.PublishAsync(msg, ct);
        await reqExAct.Should().ThrowAsync<TransientBrokerException>();

        // TaskCanceledException without caller cancellation (timeout) -> TransientBrokerException
        responder = _ => throw new TaskCanceledException("timeout");
        var timeoutAct = async () => await nonePub.PublishAsync(msg, ct);
        await timeoutAct.Should().ThrowAsync<TransientBrokerException>();

        // HTTP 429 & 408 -> TransientBrokerException
        responder = _ => new HttpResponseMessage(HttpStatusCode.TooManyRequests);
        var rateLimitAct = async () => await nonePub.PublishAsync(msg, ct);
        await rateLimitAct.Should().ThrowAsync<TransientBrokerException>();

        responder = _ => new HttpResponseMessage(HttpStatusCode.RequestTimeout);
        var reqTimeoutAct = async () => await nonePub.PublishAsync(msg, ct);
        await reqTimeoutAct.Should().ThrowAsync<TransientBrokerException>();
    }

    [Fact]
    public void ServiceCollectionExtensionsRegisterAllOverloadsAndNamedHttpClients()
    {
        var config = new ConfigurationBuilder()
            .AddInMemoryCollection(
                new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase)
                {
                    ["Messaging:Webhook:Publishers:0:PublisherName"] = "wh-cfg",
                    ["Messaging:Webhook:Publishers:0:EndpointUri"] = "https://hooks.example.com/a",
                    ["Messaging:Webhook:Publishers:0:AuthMode"] = "None",
                })
            .Build();

        var services = new ServiceCollection();
        services.AddWebhookMessagePublisher(
            new WebhookPublisherOptions
            {
                PublisherName = "wh-direct",
                EndpointUri = "https://hooks.example.com/b",
                AuthMode = WebhookAuthMode.None,
            });
        services.AddWebhookMessagePublisher(opt =>
        {
            opt.PublisherName = "wh-action";
            opt.EndpointUri = "https://hooks.example.com/c";
            opt.AuthMode = WebhookAuthMode.HmacSha256;
            opt.HmacSecret = "sec";
        });
        services.AddMessagingWebhook(config);

        using var provider = services.BuildServiceProvider();
        provider.GetServices<IMessagePublisher>().Should().HaveCount(3);
        var clientFactory = provider.GetRequiredService<IHttpClientFactory>();
        using var client = clientFactory.CreateClient("Messaging.Webhook.wh-direct");
        client.Should().NotBeNull();
    }

    private sealed class DelegateHttpMessageHandler(Func<HttpRequestMessage, HttpResponseMessage> responder)
        : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(
            HttpRequestMessage request,
            CancellationToken cancellationToken) =>
            Task.FromResult(responder?.Invoke(request) ?? throw new InvalidOperationException("Missing responder."));
    }
}
