using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using AwesomeAssertions;
using Moq;
using Xunit;

namespace AdaskoTheBeAsT.Messaging.Webhook.Test;

public sealed class WebhookMessagingTests
{
    [Theory]
    [InlineData("127.0.0.1", true)]
    [InlineData("10.0.0.1", true)]
    [InlineData("172.16.0.5", true)]
    [InlineData("192.168.1.10", true)]
    [InlineData("169.254.169.254", true)]
    [InlineData("100.64.0.1", true)]
    [InlineData("::1", true)]
    [InlineData("fc00::1", true)]
    [InlineData("fe80::1", true)]
    [InlineData("::ffff:169.254.169.254", true)]
    [InlineData("93.184.216.34", false)]
    [InlineData("2606:2800:220:1:248:1893:25c8:1946", false)]
    public void SsrfPolicyBlocksPrivateLoopbackMetadataAndAllowsPublicIps(
        string ipText,
        bool expectedBlocked)
    {
        var ip = IPAddress.Parse(ipText);
        WebhookOutboundValidationHandler.IsBlockedIpAddress(ip).Should().Be(expectedBlocked);
    }

    [Fact]
    public void HmacSignerSignsAndVerifiesStringAndBytePayloads()
    {
        var now = new DateTimeOffset(2026, 12, 8, 12, 0, 0, TimeSpan.Zero);
        const string secret = "super-secret-key";
        const string payload = """{"id":"1"}""";

        var (ts, sig) = WebhookHmacSigner.Sign(secret, payload, now);
        ts.Should().Be(now.ToUnixTimeSeconds().ToString(System.Globalization.CultureInfo.InvariantCulture));
        sig.Should().StartWith("sha256=");

        WebhookHmacSigner.Verify(secret, ts, payload, sig).Should().BeTrue();
        WebhookHmacSigner.Verify(secret, ts, """{"id":"2"}""", sig).Should().BeFalse();
        WebhookHmacSigner.Verify("wrong-secret", ts, payload, sig).Should().BeFalse();
    }

    [Fact]
    public void OptionsValidationEnforcesHttpsNoUserInfoAndAuthRequirements()
    {
        var httpBlocked = () => new WebhookPublisherOptions
        {
            PublisherName = "wh",
            EndpointUri = "http://example.com/hook",
            AuthMode = WebhookAuthMode.None,
        }.ValidateAndGetEndpointUri();
        httpBlocked.Should().Throw<ArgumentException>();

        var credsBlocked = () => new WebhookPublisherOptions
        {
            PublisherName = "wh",
            EndpointUri = "https://user:pass@example.com/hook",
            AuthMode = WebhookAuthMode.None,
        }.ValidateAndGetEndpointUri();
        credsBlocked.Should().Throw<ArgumentException>();

        var missingHmac = () => new WebhookPublisherOptions
        {
            PublisherName = "wh",
            EndpointUri = "https://example.com/hook",
            AuthMode = WebhookAuthMode.HmacSha256,
        }.ValidateAndGetEndpointUri();
        missingHmac.Should().Throw<ArgumentException>();

        var missingEntra = () => new WebhookPublisherOptions
        {
            PublisherName = "wh",
            EndpointUri = "https://example.com/hook",
            AuthMode = WebhookAuthMode.EntraClientCredentials,
            EntraTenantId = "t",
        }.ValidateAndGetEndpointUri();
        missingEntra.Should().Throw<ArgumentException>();
    }

    [Fact]
    public async Task PublisherSignsWithCustomHeadersAndMapsHttpStatusCodesAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        HttpRequestMessage? lastRequest = null;
        var nextStatus = HttpStatusCode.Accepted;

        using var handler = new StubHttpMessageHandler(req =>
        {
            lastRequest = req;
            return new HttpResponseMessage(nextStatus);
        });
#pragma warning disable IDISP014 // Unit test creates a per-test HttpClient backed by an in-memory stub handler.
        using var httpClient = new HttpClient(handler);
#pragma warning restore IDISP014
        var factory = new Mock<IHttpClientFactory>(MockBehavior.Strict);
        factory.Setup(f => f.CreateClient("wh-client")).Returns(httpClient);

        var options = new WebhookPublisherOptions
        {
            PublisherName = "wh-1",
            EndpointUri = "https://hooks.example.com/events",
            AuthMode = WebhookAuthMode.HmacSha256,
            HmacSecret = "my-secret",
            TimestampHeaderName = "X-Custom-Timestamp",
            SignatureHeaderName = "X-Custom-Sig",
            MessageIdHeaderName = "X-Event-Id",
        };

        var publisher = new WebhookMessagePublisher(options, factory.Object, "wh-client");
        var message = OutboundMessage.FromUtf8String(
            """{"status":"clean"}""",
            messageId: "ev-99",
            correlationId: "corr-99",
            subject: "scan.verdict",
            traceParent: "00-1111-2222-01",
            headers: new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["X-Tenant"] = "t1",
            });

        await publisher.PublishAsync(message, ct);

        lastRequest.Should().NotBeNull();
        lastRequest.Headers.GetValues("X-Event-Id").Single().Should().Be("ev-99");
        lastRequest.Headers.GetValues("X-Correlation-Id").Single().Should().Be("corr-99");
        lastRequest.Headers.GetValues("X-Message-Subject").Single().Should().Be("scan.verdict");
        lastRequest.Headers.GetValues("X-Tenant").Single().Should().Be("t1");
        lastRequest.Headers.GetValues(MessagingHeaderNames.TraceParent).Single().Should().Be("00-1111-2222-01");
        var ts = lastRequest.Headers.GetValues("X-Custom-Timestamp").Single();
        var sig = lastRequest.Headers.GetValues("X-Custom-Sig").Single();
        WebhookHmacSigner.Verify("my-secret", ts, """{"status":"clean"}""", sig).Should().BeTrue();

        nextStatus = HttpStatusCode.ServiceUnavailable;
        var transientAct = async () => await publisher.PublishAsync(message, ct);
        await transientAct.Should().ThrowAsync<TransientBrokerException>();

        nextStatus = HttpStatusCode.BadRequest;
        var permanentAct = async () => await publisher.PublishAsync(message, ct);
        await permanentAct.Should().ThrowAsync<InvalidOperationException>();
    }

    private sealed class StubHttpMessageHandler(Func<HttpRequestMessage, HttpResponseMessage> responder)
        : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(
            HttpRequestMessage request,
            CancellationToken cancellationToken) =>
            Task.FromResult(responder?.Invoke(request) ?? throw new InvalidOperationException("Missing responder."));
    }
}
