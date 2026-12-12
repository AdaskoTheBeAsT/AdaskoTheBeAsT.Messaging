using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using AdaskoTheBeAsT.Messaging.IntegrationTest.Shared;
using AwesomeAssertions;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Reqnroll;
using Xunit;

#pragma warning disable IDISP003, IDISP006, IDISP013 // Reqnroll scenario step class manages Kestrel test server lifecycle in IAsyncDisposable.

namespace AdaskoTheBeAsT.Messaging.Webhook.IntegrationTest.Steps;

[Binding]
[Scope(Feature = "WebhookMessageDelivery")]
public sealed class WebhookMessageDeliverySteps : IAsyncDisposable
{
    private const string HmacSecret = "integration-test-hmac-secret-value-2026";

    private readonly ConcurrentQueue<CapturedWebhookRequest> _captured = new();
    private WebApplication? _kestrelApp;
    private string _endpointUrl = string.Empty;
    private int _attemptCount;
    private Exception? _capturedException;

    private enum ReceiverBehavior
    {
        AlwaysAccept,
        FailFirstWith503,
        AlwaysBadRequest,
    }

    [Given("a real Kestrel webhook receiver that returns 503 on the first attempt and 202 thereafter")]
    public Task GivenKestrelReceiverWithInitial503Async() =>
        StartKestrelReceiverAsync(ReceiverBehavior.FailFirstWith503);

    [Given("a real Kestrel webhook receiver on loopback")]
    public Task GivenKestrelReceiverOnLoopbackAsync() => StartKestrelReceiverAsync(ReceiverBehavior.AlwaysAccept);

    [Given("a real Kestrel webhook receiver that always returns 400 Bad Request")]
    public Task GivenKestrelReceiverAlwaysReturning400Async() =>
        StartKestrelReceiverAsync(ReceiverBehavior.AlwaysBadRequest);

    [When("I publish a JSON message through AddWebhookMessagePublisher with HMAC-SHA256 signing")]
    public Task WhenIPublishSignedMessageAsync() =>
        PublishSignedMessageAsync(
            allowPrivateNetworkTargets: true,
            captureException: false,
            TestContext.Current.CancellationToken);

    [When("I publish a webhook message with AllowPrivateNetworkTargets set to false")]
    public Task WhenIPublishWithSsrfProtectionEnabledAsync() =>
        PublishSignedMessageAsync(
            allowPrivateNetworkTargets: false,
            captureException: true,
            TestContext.Current.CancellationToken);

    [When("I publish a signed webhook message and capture any failure")]
    public Task WhenIPublishSignedMessageAndCaptureFailureAsync() =>
        PublishSignedMessageAsync(
            allowPrivateNetworkTargets: true,
            captureException: true,
            TestContext.Current.CancellationToken);

    [Then(
        "Kestrel receives the retried POST with valid HMAC-SHA256 signature, trace headers, and matching JSON payload")]
    public void ThenKestrelReceivesValidSignedWebhook()
    {
        Volatile.Read(ref _attemptCount).Should().BeGreaterThanOrEqualTo(2);
        _captured.TryDequeue(out var request).Should().BeTrue();
        request.Should().NotBeNull();

        request.Headers["X-Message-Id"].Should().Be("webhook-real-1");
        request.Headers["X-Correlation-Id"].Should().Be("corr-wh-1");
        request.Headers["X-Message-Subject"].Should().Be("order.completed");
        request.Headers["X-Tenant"].Should().Be("tenant-eu");
        request.Headers[MessagingHeaderNames.TraceParent]
            .Should()
            .Be("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01");
        request.Headers[MessagingHeaderNames.TraceState].Should().Be("vendor=messaging");

        var timestamp = request.Headers[WebhookHmacSigner.DefaultTimestampHeaderName];
        var signature = request.Headers[WebhookHmacSigner.DefaultSignatureHeaderName];
        WebhookHmacSigner.Verify(HmacSecret, timestamp, request.Body, signature).Should().BeTrue();

        var parsed = ContainerTestGuard.DeserializePayload(request.Body);
        parsed.Id.Should().Be("webhook-real-1");
        parsed.Kind.Should().Be("outbound");
        parsed.Sequence.Should().Be(17);
    }

    [Then("the request is rejected before reaching Kestrel")]
    public void ThenRequestIsRejectedBeforeReachingKestrel()
    {
        _capturedException.Should().NotBeNull();
        Volatile.Read(ref _attemptCount).Should().Be(0);
        _captured.Should().BeEmpty();
    }

    [Then("the delivery fails with InvalidOperationException after exactly one attempt")]
    public void ThenDeliveryFailsImmediatelyWithoutRetry()
    {
        _capturedException.Should().BeOfType<InvalidOperationException>();
        _capturedException.Message.Should().Contain("400");
        Volatile.Read(ref _attemptCount).Should().Be(1);
        _captured.Should().BeEmpty();
    }

    public async ValueTask DisposeAsync()
    {
        if (_kestrelApp is not null)
        {
            await _kestrelApp.StopAsync(CancellationToken.None);
            await _kestrelApp.DisposeAsync();
            _kestrelApp = null;
        }
    }

    private async Task PublishSignedMessageAsync(
        bool allowPrivateNetworkTargets,
        bool captureException,
        CancellationToken ct)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddWebhookMessagePublisher(options =>
        {
            options.PublisherName = allowPrivateNetworkTargets ? "kestrel-hook" : "blocked-hook";
            options.EndpointUri = _endpointUrl;
            options.AuthMode = WebhookAuthMode.HmacSha256;
            options.HmacSecret = HmacSecret;
            options.AllowPrivateNetworkTargets = allowPrivateNetworkTargets;
            options.AllowInsecureHttpForTesting = true;
            options.TimeoutSeconds = 10;
        });

        await using var provider = services.BuildServiceProvider();
        var publisher = provider.GetRequiredService<IMessagePublisher>();

        var message = OutboundMessage.FromJson(
            new ContainerTestGuard.IntegrationPayload("webhook-real-1", "corr-wh-1", "outbound", 17),
            ContainerTestGuard.IntegrationPayloadJsonContext.Default.IntegrationPayload,
            messageId: "webhook-real-1",
            correlationId: "corr-wh-1",
            subject: "order.completed",
            traceParent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            traceState: "vendor=messaging",
            headers: new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["X-Tenant"] = "tenant-eu",
            });

        if (!captureException)
        {
            await publisher.PublishAsync(message, ct);
            return;
        }

        try
        {
            await publisher.PublishAsync(message, ct);
        }
        catch (Exception ex)
        {
            _capturedException = ex;
        }
    }

    private async Task StartKestrelReceiverAsync(ReceiverBehavior behavior)
    {
        var ct = TestContext.Current.CancellationToken;
        var builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls("http://127.0.0.1:0");

        _kestrelApp = builder.Build();
        _kestrelApp.MapPost(
            "/messages",
            async (HttpContext httpContext) =>
            {
                var attempt = Interlocked.Increment(ref _attemptCount);
                if (behavior == ReceiverBehavior.AlwaysBadRequest)
                {
                    return Results.BadRequest("Invalid payload");
                }

                if (behavior == ReceiverBehavior.FailFirstWith503
                    && attempt == 1)
                {
                    return Results.StatusCode(StatusCodes.Status503ServiceUnavailable);
                }

                using var reader = new StreamReader(httpContext.Request.Body);
                var body = await reader.ReadToEndAsync(httpContext.RequestAborted);
                var headers = httpContext.Request.Headers.ToDictionary(
                    kvp => kvp.Key,
                    kvp => kvp.Value.ToString(),
                    StringComparer.OrdinalIgnoreCase);

                _captured.Enqueue(new CapturedWebhookRequest(body, headers));
                return Results.Accepted();
            });

        await _kestrelApp.StartAsync(ct);

        var addresses = _kestrelApp.Services.GetRequiredService<IServer>()
            .Features.Get<IServerAddressesFeature>()!
            .Addresses;
        var baseAddress = addresses.First();
        _endpointUrl = $"{baseAddress.TrimEnd('/')}/messages";
    }

    private sealed record CapturedWebhookRequest(
        string Body,
        Dictionary<string, string> Headers);
}
