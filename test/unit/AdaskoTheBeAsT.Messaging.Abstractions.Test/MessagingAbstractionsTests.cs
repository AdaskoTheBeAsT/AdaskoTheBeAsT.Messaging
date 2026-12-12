using System;
using System.Collections.Generic;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using AwesomeAssertions;
using Microsoft.Extensions.DependencyInjection;
using Moq;
using Xunit;

namespace AdaskoTheBeAsT.Messaging.Abstractions.Test;

public sealed partial class MessagingAbstractionsTests
{
    [Fact]
    public void OutboundMessageFromUtf8StringAndFromJsonRoundTripCleanly()
    {
        var raw = OutboundMessage.FromUtf8String(
            "hello-world",
            messageId: "m-1",
            correlationId: "c-1",
            subject: "greeting",
            contentType: "text/plain",
            partitionKey: "p-1",
            traceParent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            traceState: "vendor=1",
            headers: new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                ["x-custom"] = "val",
            });

        raw.GetBodyAsUtf8String().Should().Be("hello-world");
        raw.MessageId.Should().Be("m-1");
        raw.CorrelationId.Should().Be("c-1");
        raw.Subject.Should().Be("greeting");
        raw.ContentType.Should().Be("text/plain");
        raw.PartitionKey.Should().Be("p-1");
        raw.TraceParent.Should().Be("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01");
        raw.TraceState.Should().Be("vendor=1");
        raw.Headers.Should().ContainKey("x-custom");

        var payload = new SamplePayload("job-42", 7);
        var jsonMessage = OutboundMessage.FromJson(
            payload,
            SampleJsonContext.Default.SamplePayload,
            messageId: "m-2");

        jsonMessage.ContentType.Should().Be("application/json");
        var ok = JsonMessageSerializer.TryDeserialize(
            jsonMessage.Body.Span,
            SampleJsonContext.Default.SamplePayload,
            out var roundTripped,
            out var error);

        ok.Should().BeTrue();
        error.Should().BeNull();
        roundTripped.Should().Be(payload);
    }

    [Fact]
    public void JsonMessageSerializerReturnsFalseOnEmptyOrMalformedPayload()
    {
        JsonMessageSerializer
            .TryDeserialize(ReadOnlySpan<byte>.Empty, SampleJsonContext.Default.SamplePayload, out _, out var emptyErr)
            .Should()
            .BeFalse();
        emptyErr.Should().NotBeNullOrWhiteSpace();

        JsonMessageSerializer
            .TryDeserialize("{not-json", SampleJsonContext.Default.SamplePayload, out _, out var badErr)
            .Should()
            .BeFalse();
        badErr.Should().NotBeNullOrWhiteSpace();
    }

    [Fact]
    public async Task MessagingExtensionsPublishAndDeserializeJsonAsync()
    {
        OutboundMessage? captured = null;
        var publisher = new Mock<IMessagePublisher>(MockBehavior.Strict);
        publisher.SetupGet(p => p.PublisherName).Returns("pub-1");
        publisher
            .Setup(p => p.PublishAsync(It.IsAny<OutboundMessage>(), It.IsAny<CancellationToken>()))
            .Callback<OutboundMessage, CancellationToken>((
                m,
                _) => captured = m)
            .Returns(Task.CompletedTask);

        var payload = new SamplePayload("item-9", 3);
        await publisher.Object.PublishJsonAsync(
            payload,
            SampleJsonContext.Default.SamplePayload,
            messageId: "msg-9",
            correlationId: "corr-9",
            subject: "sample.created",
            cancellationToken: TestContext.Current.CancellationToken);

        captured.Should().NotBeNull();
        captured.MessageId.Should().Be("msg-9");
        captured.CorrelationId.Should().Be("corr-9");
        captured.Subject.Should().Be("sample.created");

        var lease = new Mock<IMessageLease>(MockBehavior.Strict);
        lease.SetupGet(l => l.Body).Returns(captured.Body);

        lease.Object.GetBodyAsUtf8String().Should().Contain("item-9");
        lease.Object
            .TryDeserializeJson(SampleJsonContext.Default.SamplePayload, out var parsed, out var err)
            .Should()
            .BeTrue();
        err.Should().BeNull();
        parsed.Should().Be(payload);
    }

    [Fact]
    public void ResolversResolveNamedDefaultAndThrowOnUnknownOrDuplicate()
    {
        var sourceA = new Mock<IMessageSource>(MockBehavior.Strict);
        sourceA.SetupGet(s => s.SourceName).Returns("alpha");
        var sourceB = new Mock<IMessageSource>(MockBehavior.Strict);
        sourceB.SetupGet(s => s.SourceName).Returns("beta");

        var pubA = new Mock<IMessagePublisher>(MockBehavior.Strict);
        pubA.SetupGet(p => p.PublisherName).Returns("out-a");

        var services = new ServiceCollection();
        services.AddMessagingAbstractions(options =>
        {
            options.DefaultSourceName = "beta";
            options.DefaultPublisherName = "out-a";
        });
        services.AddSingleton(sourceA.Object);
        services.AddSingleton(sourceB.Object);
        services.AddSingleton(pubA.Object);

        using var provider = services.BuildServiceProvider();
        var sourceResolver = provider.GetRequiredService<IMessageSourceResolver>();
        var publisherResolver = provider.GetRequiredService<IMessagePublisherResolver>();

        sourceResolver.GetRequiredSource("ALPHA").Should().BeSameAs(sourceA.Object);
        sourceResolver.GetRequiredSource().Should().BeSameAs(sourceB.Object);
        sourceResolver.TryGetSource("missing", out _).Should().BeFalse();
        sourceResolver.SourceNames.Should().BeEquivalentTo("alpha", "beta");
        var missingSourceAct = () => sourceResolver.GetRequiredSource("missing");
        missingSourceAct.Should().Throw<MessageSourceNotFoundException>();

        publisherResolver.GetRequiredPublisher().Should().BeSameAs(pubA.Object);
        publisherResolver.TryGetPublisher("OUT-A", out var foundPub).Should().BeTrue();
        foundPub.Should().BeSameAs(pubA.Object);
        publisherResolver.PublisherNames.Should().BeEquivalentTo("out-a");
        var missingPubAct = () => publisherResolver.GetRequiredPublisher("nope");
        missingPubAct.Should().Throw<MessagePublisherNotFoundException>();
    }

    [Fact]
    public void DuplicateSourceOrPublisherNamesThrowInvalidOperationException()
    {
        var s1 = new Mock<IMessageSource>(MockBehavior.Strict);
        s1.SetupGet(s => s.SourceName).Returns("dup");
        var s2 = new Mock<IMessageSource>(MockBehavior.Strict);
        s2.SetupGet(s => s.SourceName).Returns("DUP");

        var duplicateSources = () => new MessageSourceResolver([s1.Object, s2.Object]);
        duplicateSources.Should().Throw<InvalidOperationException>();

        var p1 = new Mock<IMessagePublisher>(MockBehavior.Strict);
        p1.SetupGet(p => p.PublisherName).Returns("dup");
        var p2 = new Mock<IMessagePublisher>(MockBehavior.Strict);
        p2.SetupGet(p => p.PublisherName).Returns("DUP");

        var duplicatePublishers = () => new MessagePublisherResolver([p1.Object, p2.Object]);
        duplicatePublishers.Should().Throw<InvalidOperationException>();
    }

    [Fact]
    public void ExceptionsPreserveBrokerAndEntityNames()
    {
        var inner = new InvalidOperationException("boom");
        var transient = new TransientBrokerException("kafka", "timeout", inner);
        transient.BrokerName.Should().Be("kafka");
        transient.InnerException.Should().BeSameAs(inner);

        var sourceNotFound = new MessageSourceNotFoundException("jobs");
        sourceNotFound.SourceName.Should().Be("jobs");

        var pubNotFound = new MessagePublisherNotFoundException("events");
        pubNotFound.PublisherName.Should().Be("events");
    }

    internal sealed record SamplePayload(
        string Id,
        int Count);

    [JsonSerializable(typeof(SamplePayload))]
    internal sealed partial class SampleJsonContext : JsonSerializerContext;
}
