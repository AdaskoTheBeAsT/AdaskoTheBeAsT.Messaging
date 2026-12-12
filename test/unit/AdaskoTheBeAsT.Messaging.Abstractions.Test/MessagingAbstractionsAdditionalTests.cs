using System;
using System.Collections.Generic;
using System.Text;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using AwesomeAssertions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Moq;
using Xunit;

namespace AdaskoTheBeAsT.Messaging.Abstractions.Test;

public sealed class MessagingAbstractionsAdditionalTests
{
    [Fact]
    public async Task DelegateMessageLeaseSupportsAsyncAndSyncAbandonAndBaseDefaultsAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var metadata = new MessageLeaseMetadata
        {
            DeliveryId = "del-1",
            DeliveryCount = 3,
            Body = Encoding.UTF8.GetBytes("payload"),
            MessageId = "msg-1",
            CorrelationId = "corr-1",
            Subject = "subj-1",
            ContentType = "text/plain",
            PartitionKey = "pk-1",
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                ["x-a"] = "1",
            },
            TraceParent = "00-1111-2222-01",
            TraceState = "rojo=1",
        };

        var completed = false;
        var abandonedAsync = false;
        string? dlqReason = null;
        string? dlqDesc = null;

        await using var asyncLease = new DelegateMessageLease(
            metadata,
            _ =>
            {
                completed = true;
                return Task.CompletedTask;
            },
            _ =>
            {
                abandonedAsync = true;
                return Task.CompletedTask;
            },
            (
                reason,
                desc,
                _) =>
            {
                dlqReason = reason;
                dlqDesc = desc;
                return Task.CompletedTask;
            });

        asyncLease.DeliveryId.Should().Be("del-1");
        asyncLease.DeliveryCount.Should().Be(3);
        asyncLease.Body.ToArray().Should().Equal(Encoding.UTF8.GetBytes("payload"));
        asyncLease.MessageId.Should().Be("msg-1");
        asyncLease.CorrelationId.Should().Be("corr-1");
        asyncLease.Subject.Should().Be("subj-1");
        asyncLease.ContentType.Should().Be("text/plain");
        asyncLease.PartitionKey.Should().Be("pk-1");
        asyncLease.Headers.Should().ContainKey("x-a");
        asyncLease.TraceParent.Should().Be("00-1111-2222-01");
        asyncLease.TraceState.Should().Be("rojo=1");
        asyncLease.RecommendedRenewInterval.Should().Be(TimeSpan.Zero);

        await asyncLease.RenewLockAsync(ct);
        await asyncLease.CompleteAsync(ct);
        await asyncLease.AbandonAsync(TimeSpan.FromSeconds(5), "retry", ct);
        await asyncLease.DeadLetterAsync("invalid", "bad body", ct);

        completed.Should().BeTrue();
        abandonedAsync.Should().BeTrue();
        dlqReason.Should().Be("invalid");
        dlqDesc.Should().Be("bad body");

        var abandonedSync = false;
        var defaultMetadata = new MessageLeaseMetadata
        {
            DeliveryId = "del-2",
        };
        defaultMetadata.DeliveryCount.Should().Be(1);
        defaultMetadata.Headers.Should().BeEmpty();

        await using var syncLease = new DelegateMessageLease(
            defaultMetadata,
            _ => Task.CompletedTask,
            () => abandonedSync = true,
            (
                _,
                _,
                _) => Task.CompletedTask);

        await syncLease.AbandonAsync(cancellationToken: ct);
        abandonedSync.Should().BeTrue();
    }

    [Fact]
    public void DelegateMessageLeaseThrowsOnNullArguments()
    {
        var metadata = new MessageLeaseMetadata
        {
            DeliveryId = "d-1",
        };

        var nullMetadata = () => new DelegateMessageLease(
            null!,
            _ => Task.CompletedTask,
            _ => Task.CompletedTask,
            (
                _,
                _,
                _) => Task.CompletedTask);
        nullMetadata.Should().Throw<ArgumentNullException>();

        var nullComplete = () => new DelegateMessageLease(
            metadata,
            null!,
            _ => Task.CompletedTask,
            (
                _,
                _,
                _) => Task.CompletedTask);
        nullComplete.Should().Throw<ArgumentNullException>();

        var nullAbandon = () => new DelegateMessageLease(
            metadata,
            _ => Task.CompletedTask,
            (Func<CancellationToken, Task>)null!,
            (
                _,
                _,
                _) => Task.CompletedTask);
        nullAbandon.Should().Throw<ArgumentNullException>();

        var nullSyncAbandon = () => new DelegateMessageLease(
            metadata,
            _ => Task.CompletedTask,
            (Action)null!,
            (
                _,
                _,
                _) => Task.CompletedTask);
        nullSyncAbandon.Should().Throw<ArgumentNullException>();

        var nullDlq = () => new DelegateMessageLease(
            metadata,
            _ => Task.CompletedTask,
            _ => Task.CompletedTask,
            null!);
        nullDlq.Should().Throw<ArgumentNullException>();
    }

    [Fact]
    public async Task MessageChannelHelperHandlesDrainWaitTimeoutCompletionAndCancellationAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var channel = Channel.CreateUnbounded<string>();

        // maxMessages <= 0 returns empty immediately
        var zero = await MessageChannelHelper.ReceiveBufferedAsync(
            channel.Reader,
            0,
            TimeSpan.FromMilliseconds(50),
            NoOpDrain,
            ct);
        zero.Should().BeEmpty();

        // Immediate drain returns without waiting
        await channel.Writer.WriteAsync("item-1", ct);
        var immediate = await MessageChannelHelper.ReceiveBufferedAsync(
            channel.Reader,
            5,
            TimeSpan.FromMilliseconds(50),
            (
                leases,
                max) =>
            {
                while (leases.Count < max
                       && channel.Reader.TryRead(out var item))
                {
                    leases.Add(CreateStubLease(item));
                }
            },
            ct);
        immediate.Should().ContainSingle();
        immediate[0].DeliveryId.Should().Be("item-1");

        // Waiting receives item written concurrently
        var writerTask = Task.Run(
            async () =>
            {
                await Task.Delay(25, ct);
                await channel.Writer.WriteAsync("item-2", ct);
            },
            ct);
        var waited = await MessageChannelHelper.ReceiveBufferedAsync(
            channel.Reader,
            5,
            TimeSpan.FromSeconds(1),
            (
                leases,
                max) =>
            {
                while (leases.Count < max
                       && channel.Reader.TryRead(out var item))
                {
                    leases.Add(CreateStubLease(item));
                }
            },
            ct);
        await writerTask;
        waited.Should().ContainSingle();
        waited[0].DeliveryId.Should().Be("item-2");

        // Timeout returns empty list (including maxWaitTime <= Zero defaulting to 100ms)
        var timedOut = await MessageChannelHelper.ReceiveBufferedAsync(
            channel.Reader,
            5,
            TimeSpan.Zero,
            NoOpDrain,
            ct);
        timedOut.Should().BeEmpty();

        // Caller cancellation propagates OperationCanceledException
        using var callerCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        await callerCts.CancelAsync();
        var canceledAct = async () => await MessageChannelHelper.ReceiveBufferedAsync(
            channel.Reader,
            5,
            TimeSpan.FromSeconds(5),
            NoOpDrain,
            callerCts.Token);
        await canceledAct.Should().ThrowAsync<OperationCanceledException>();

        // Completed empty channel returns empty list
        channel.Writer.Complete();
        var completed = await MessageChannelHelper.ReceiveBufferedAsync(
            channel.Reader,
            5,
            TimeSpan.FromSeconds(1),
            NoOpDrain,
            ct);
        completed.Should().BeEmpty();
    }

    [Fact]
    public void MessagingMetadataHelperResolvesHeadersOverridesAndAttributes()
    {
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
        {
            [MessagingHeaderNames.MessageId] = " hdr-msg ",
            [MessagingHeaderNames.CorrelationId] = " hdr-corr ",
            [MessagingHeaderNames.Subject] = " hdr-sub ",
            [MessagingHeaderNames.ContentType] = " text/plain ",
            [MessagingHeaderNames.TraceParent] = " 00-aa-bb-01 ",
            [MessagingHeaderNames.TraceState] = " s=1 ",
            ["blank"] = "   ",
        };

        MessagingMetadataHelper.GetHeaderValue(headers, MessagingHeaderNames.MessageId).Should().Be("hdr-msg");
        MessagingMetadataHelper.GetHeaderValue(headers, "blank").Should().BeNull();
        MessagingMetadataHelper.GetHeaderValue(headers, "missing").Should().BeNull();

        MessagingMetadataHelper
            .ResolveValueOrHeader("primary", headers, MessagingHeaderNames.MessageId)
            .Should()
            .Be("primary");
        MessagingMetadataHelper
            .ResolveValueOrHeader("   ", headers, MessagingHeaderNames.MessageId)
            .Should()
            .Be("hdr-msg");

        var fromHeaders = MessagingMetadataHelper.CreateLeaseMetadata(
            "fallback-1",
            2,
            Encoding.UTF8.GetBytes("body"),
            headers);
        fromHeaders.DeliveryId.Should().Be("hdr-msg");
        fromHeaders.MessageId.Should().Be("hdr-msg");
        fromHeaders.CorrelationId.Should().Be("hdr-corr");
        fromHeaders.Subject.Should().Be("hdr-sub");
        fromHeaders.ContentType.Should().Be("text/plain");
        fromHeaders.PartitionKey.Should().BeNull();
        fromHeaders.TraceParent.Should().Be("00-aa-bb-01");
        fromHeaders.TraceState.Should().Be("s=1");

        var withOverrides = MessagingMetadataHelper.CreateLeaseMetadata(
            "fallback-2",
            1,
            ReadOnlyMemory<byte>.Empty,
            new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
            new MessageEnvelopeOverrides(
                MessageId: null,
                CorrelationId: "ov-corr",
                Subject: "ov-sub",
                ContentType: "application/xml",
                PartitionKey: "ov-pk"));
        withOverrides.DeliveryId.Should().Be("fallback-2");
        withOverrides.MessageId.Should().BeNull();
        withOverrides.CorrelationId.Should().Be("ov-corr");
        withOverrides.Subject.Should().Be("ov-sub");
        withOverrides.ContentType.Should().Be("application/xml");
        withOverrides.PartitionKey.Should().Be("ov-pk");

        var outbound = OutboundMessage.FromUtf8String(
            "hi",
            messageId: " m-1 ",
            correlationId: " c-1 ",
            subject: " s-1 ",
            contentType: " text/plain ",
            traceParent: " tp-1 ",
            traceState: " ts-1 ",
            headers: new Dictionary<string, string>(StringComparer.Ordinal)
            {
                [" custom "] = "val",
                ["  "] = "ignored",
                ["empty"] = string.Empty,
            });

        var withSubject = MessagingMetadataHelper.BuildStringAttributes(outbound, static v => v);
        withSubject.Should().ContainKey("custom").WhoseValue.Should().Be("val");
        withSubject.Should().NotContainKey("empty");
        withSubject[MessagingHeaderNames.MessageId].Should().Be("m-1");
        withSubject[MessagingHeaderNames.CorrelationId].Should().Be("c-1");
        withSubject[MessagingHeaderNames.Subject].Should().Be("s-1");
        withSubject[MessagingHeaderNames.ContentType].Should().Be("text/plain");
        withSubject[MessagingHeaderNames.TraceParent].Should().Be("tp-1");
        withSubject[MessagingHeaderNames.TraceState].Should().Be("ts-1");

        var withoutSubject = MessagingMetadataHelper.BuildStringAttributes(
            outbound,
            static v => v,
            includeSubject: false);
        withoutSubject.Should().NotContainKey(MessagingHeaderNames.Subject);
    }

    [Fact]
    public void JsonMessageSerializerHandlesSerializeAndAllTryDeserializeBranches()
    {
        var payload = new MessagingAbstractionsTests.SamplePayload("abc", 42);
        var json = JsonMessageSerializer.Serialize(
            payload,
            MessagingAbstractionsTests.SampleJsonContext.Default.SamplePayload);
        json.Should().Contain("abc");

        var bytes = JsonMessageSerializer.SerializeToUtf8Bytes(
            payload,
            MessagingAbstractionsTests.SampleJsonContext.Default.SamplePayload);
        bytes.Should().NotBeEmpty();

        JsonMessageSerializer
            .TryDeserialize(
                json,
                MessagingAbstractionsTests.SampleJsonContext.Default.SamplePayload,
                out var fromString,
                out var stringErr)
            .Should()
            .BeTrue();
        stringErr.Should().BeNull();
        fromString.Should().Be(payload);

        JsonMessageSerializer
            .TryDeserialize(
                "   ",
                MessagingAbstractionsTests.SampleJsonContext.Default.SamplePayload,
                out _,
                out var emptyStringErr)
            .Should()
            .BeFalse();
        emptyStringErr.Should().Contain("empty");

        JsonMessageSerializer
            .TryDeserialize(
                "null",
                MessagingAbstractionsTests.SampleJsonContext.Default.SamplePayload,
                out _,
                out var nullStringErr)
            .Should()
            .BeFalse();
        nullStringErr.Should().Contain("null");

        JsonMessageSerializer
            .TryDeserialize(
                "null"u8,
                MessagingAbstractionsTests.SampleJsonContext.Default.SamplePayload,
                out _,
                out var nullBytesErr)
            .Should()
            .BeFalse();
        nullBytesErr.Should().Contain("null");

        JsonMessageSerializer
            .TryDeserialize(
                "{bad"u8,
                MessagingAbstractionsTests.SampleJsonContext.Default.SamplePayload,
                out _,
                out var badBytesErr)
            .Should()
            .BeFalse();
        badBytesErr.Should().Contain("Invalid");
    }

    [Fact]
    public void ExceptionsCoverAllConstructors()
    {
        var inner = new InvalidOperationException("root");

        var baseDefault = new MessagingException();
        baseDefault.Message.Should().NotBeNullOrEmpty();
        var baseMsg = new MessagingException("msg");
        baseMsg.Message.Should().Be("msg");
        var baseInner = new MessagingException("msg2", inner);
        baseInner.InnerException.Should().BeSameAs(inner);

        var transientDefault = new TransientBrokerException();
        transientDefault.BrokerName.Should().BeNull();
        var transientMsg = new TransientBrokerException("transient");
        transientMsg.Message.Should().Be("transient");
        var transientInner = new TransientBrokerException("transient2", inner);
        transientInner.InnerException.Should().BeSameAs(inner);
        var transientBroker = new TransientBrokerException("sqs", "throttled", inner);
        transientBroker.BrokerName.Should().Be("sqs");

        var pubDefault = new MessagePublisherNotFoundException();
        pubDefault.PublisherName.Should().BeNull();
        var pubInner = new MessagePublisherNotFoundException("missing", inner);
        pubInner.InnerException.Should().BeSameAs(inner);

        var srcDefault = new MessageSourceNotFoundException();
        srcDefault.SourceName.Should().BeNull();
        var srcInner = new MessageSourceNotFoundException("missing", inner);
        srcInner.InnerException.Should().BeSameAs(inner);
    }

    [Fact]
    public void ResolversHandleSingleImplicitDefaultMultipleWithoutDefaultAndInvalidNames()
    {
        var options = new MessagingOptions
        {
            DefaultPublisherName = "pub-default",
            DefaultSourceName = "src-default",
        };
        MessagingOptions.SectionName.Should().Be(nameof(Messaging));
        options.DefaultPublisherName.Should().Be("pub-default");
        options.DefaultSourceName.Should().Be("src-default");

        var blankPub = new Mock<IMessagePublisher>(MockBehavior.Strict);
        blankPub.SetupGet(p => p.PublisherName).Returns("   ");
        var blankPubAct = () => new MessagePublisherResolver([blankPub.Object]);
        blankPubAct.Should().Throw<ArgumentException>();

        var blankSrc = new Mock<IMessageSource>(MockBehavior.Strict);
        blankSrc.SetupGet(s => s.SourceName).Returns("   ");
        var blankSrcAct = () => new MessageSourceResolver([blankSrc.Object]);
        blankSrcAct.Should().Throw<ArgumentException>();

        var pub1 = new Mock<IMessagePublisher>(MockBehavior.Strict);
        pub1.SetupGet(p => p.PublisherName).Returns("p1");
        var pub2 = new Mock<IMessagePublisher>(MockBehavior.Strict);
        pub2.SetupGet(p => p.PublisherName).Returns("p2");

        // Single registration resolves implicitly when no default configured
        var singlePubResolver = new MessagePublisherResolver([pub1.Object]);
        singlePubResolver.GetRequiredPublisher().Should().BeSameAs(pub1.Object);

        // Multiple registrations without default fail cleanly
        var multiPubResolver = new MessagePublisherResolver([pub1.Object, pub2.Object]);
        multiPubResolver.TryGetPublisher(publisherName: null, out _).Should().BeFalse();
        var multiPubAct = () => multiPubResolver.GetRequiredPublisher();
        multiPubAct.Should().Throw<MessagePublisherNotFoundException>().Which.PublisherName.Should().Be("(default)");

        // Missing configured default surfaces configured default name
        var missingDefaultPub = new MessagePublisherResolver(
            [pub1.Object],
            Options.Create(
                new MessagingOptions
                {
                    DefaultPublisherName = "missing-default",
                }));
        var missingDefaultPubAct = () => missingDefaultPub.GetRequiredPublisher();
        missingDefaultPubAct
            .Should()
            .Throw<MessagePublisherNotFoundException>()
            .Which.PublisherName.Should()
            .Be("missing-default");

        var src1 = new Mock<IMessageSource>(MockBehavior.Strict);
        src1.SetupGet(s => s.SourceName).Returns("s1");
        var src2 = new Mock<IMessageSource>(MockBehavior.Strict);
        src2.SetupGet(s => s.SourceName).Returns("s2");

        var singleSrcResolver = new MessageSourceResolver([src1.Object]);
        singleSrcResolver.GetRequiredSource().Should().BeSameAs(src1.Object);

        var multiSrcResolver = new MessageSourceResolver([src1.Object, src2.Object]);
        multiSrcResolver.TryGetSource(sourceName: null, out _).Should().BeFalse();
        var multiSrcAct = () => multiSrcResolver.GetRequiredSource();
        multiSrcAct.Should().Throw<MessageSourceNotFoundException>().Which.SourceName.Should().Be("(default)");

        var missingDefaultSrc = new MessageSourceResolver(
            [src1.Object],
            Options.Create(
                new MessagingOptions
                {
                    DefaultSourceName = "missing-src",
                }));
        var missingDefaultSrcAct = () => missingDefaultSrc.GetRequiredSource();
        missingDefaultSrcAct
            .Should()
            .Throw<MessageSourceNotFoundException>()
            .Which.SourceName.Should()
            .Be("missing-src");

        // Parameterless AddMessagingAbstractions registration
        var services = new ServiceCollection();
        services.AddMessagingAbstractions();
        using var provider = services.BuildServiceProvider();
        provider.GetRequiredService<IMessagePublisherResolver>().PublisherNames.Should().BeEmpty();
        provider.GetRequiredService<IMessageSourceResolver>().SourceNames.Should().BeEmpty();
    }

    private static void NoOpDrain(
        List<IMessageLease> leases,
        int maxMessages)
    {
        // Intentionally empty drain callback for testing empty/timeout/canceled wait paths.
    }

    private static DelegateMessageLease CreateStubLease(string id) =>
        new(
            new MessageLeaseMetadata
            {
                DeliveryId = id,
            },
            _ => Task.CompletedTask,
            _ => Task.CompletedTask,
            (
                _,
                _,
                _) => Task.CompletedTask);
}
