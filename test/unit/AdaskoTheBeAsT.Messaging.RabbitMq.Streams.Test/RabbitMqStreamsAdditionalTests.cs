using System;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using AwesomeAssertions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;
using Xunit;

namespace AdaskoTheBeAsT.Messaging.RabbitMq.Streams.Test;

public sealed class RabbitMqStreamsAdditionalTests
{
    [Fact]
    public async Task OptionsHelperAndConstructorsCoverAllBranchesAsync()
    {
        RabbitMqStreamsProvidersOptions.SectionName.Should().Be("Messaging:RabbitMqStreams");
        var providerOpts = new RabbitMqStreamsProvidersOptions();
        providerOpts.Sources.Should().BeEmpty();
        providerOpts.Publishers.Should().BeEmpty();

        var pubOpts = new RabbitMqStreamsPublisherOptions
        {
            PublisherName = "s-pub",
            HostName = "127.0.0.1",
            Port = 0,
            VirtualHost = " /vh ",
            UserName = "u",
            Password = "p",
            UseTls = true,
            ResolveToConfiguredEndpoint = true,
            ClientProvidedName = " custom ",
            Stream = "orders",
            ConfirmTimeoutSeconds = 999,
        };
        var pubCfg = RabbitMqStreamsHelper.BuildSystemConfig(pubOpts);
        pubCfg.Endpoints.Should()
            .ContainSingle()
            .Which.Should()
            .BeOfType<IPEndPoint>()
            .Which.Port.Should()
            .Be(5551);
        pubCfg.VirtualHost.Should().Be("/vh");
        pubCfg.ClientProvidedName.Should().Be("custom");
        pubCfg.Ssl.Enabled.Should().BeTrue();
        pubCfg.Ssl.ServerName.Should().Be("127.0.0.1");
        pubCfg.AddressResolver.Should().NotBeNull();

        var srcOpts = new RabbitMqStreamsSourceOptions
        {
            SourceName = "s-src",
            HostName = " broker.local ",
            Port = 0,
            VirtualHost = " ",
            Stream = "events",
            ConsumerName = "c1",
            DeadLetterStream = "events-dlq",
            InitialCredits = 0,
        };
        var srcCfg = RabbitMqStreamsHelper.BuildSystemConfig(srcOpts);
        srcCfg.Endpoints.Should()
            .ContainSingle()
            .Which.Should()
            .BeOfType<DnsEndPoint>()
            .Which.Port.Should()
            .Be(5552);
        srcCfg.VirtualHost.Should().Be("/");
        srcCfg.ClientProvidedName.Should().Be("AdaskoTheBeAsT.Messaging");
        srcCfg.AddressResolver.Should().BeNull();

        RabbitMqStreamsHelper.ExtractHeaders(properties: null).Should().BeEmpty();
        var extracted = RabbitMqStreamsHelper.ExtractHeaders(
            new Dictionary<string, object>(StringComparer.Ordinal)
            {
                [" "] = "skip",
                ["blank"] = "  ",
                ["str"] = " v1 ",
                ["bytes"] = Encoding.UTF8.GetBytes("v2"),
                ["num"] = 99,
            });
        extracted.Should().HaveCount(3);
        extracted["str"].Should().Be("v1");
        extracted["bytes"].Should().Be("v2");
        extracted["num"].Should().Be("99");

        RabbitMqStreamsHelper.IsTransientException(new SocketException()).Should().BeTrue();
        RabbitMqStreamsHelper.IsTransientException(new IOException("io")).Should().BeTrue();
        RabbitMqStreamsHelper.IsTransientException(new TimeoutException()).Should().BeTrue();
        RabbitMqStreamsHelper.IsTransientException(new InvalidOperationException()).Should().BeFalse();

        // Publisher validation
        var missingPubName = () => new RabbitMqStreamsMessagePublisher(
            new RabbitMqStreamsPublisherOptions
            {
                Stream = "s",
            });
        missingPubName.Should().Throw<ArgumentException>();

        var missingPubHost = () => new RabbitMqStreamsMessagePublisher(
            new RabbitMqStreamsPublisherOptions
            {
                PublisherName = "p",
                HostName = " ",
                Stream = "s",
            });
        missingPubHost.Should().Throw<ArgumentException>();

        var missingPubStream = () => new RabbitMqStreamsMessagePublisher(
            new RabbitMqStreamsPublisherOptions
            {
                PublisherName = "p",
            });
        missingPubStream.Should().Throw<ArgumentException>();

        await using (var validPub = new RabbitMqStreamsMessagePublisher(pubOpts))
        {
            validPub.PublisherName.Should().Be("s-pub");
        }

        // Source validation
        var missingSrcName = () => new RabbitMqStreamsMessageSource(
            new RabbitMqStreamsSourceOptions
            {
                SourceName = " ",
                Stream = "s",
            });
        missingSrcName.Should().Throw<ArgumentException>();

        var missingSrcHost = () => new RabbitMqStreamsMessageSource(
            new RabbitMqStreamsSourceOptions
            {
                SourceName = "s",
                HostName = " ",
                Stream = "s",
            });
        missingSrcHost.Should().Throw<ArgumentException>();

        var missingSrcStream = () => new RabbitMqStreamsMessageSource(
            new RabbitMqStreamsSourceOptions
            {
                SourceName = "s",
            });
        missingSrcStream.Should().Throw<ArgumentException>();

        var missingSrcConsumer = () => new RabbitMqStreamsMessageSource(
            new RabbitMqStreamsSourceOptions
            {
                SourceName = "s",
                Stream = "st",
                ConsumerName = " ",
            });
        missingSrcConsumer.Should().Throw<ArgumentException>();

        await using var validSrc = new RabbitMqStreamsMessageSource(srcOpts);
        validSrc.SourceName.Should().Be("s-src");
    }

    [Fact]
    public async Task PublisherAndSourceCoverEdgeCasesCompleteAndDisposalAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        Message? captured = null;

        await using var pub = new RabbitMqStreamsMessagePublisher(
            "rmqs-edge",
            "orders",
            (
                msg,
                _) =>
            {
                captured = msg;
                return Task.FromResult(ConfirmationStatus.Confirmed);
            });

        await pub.PublishAsync(
            OutboundMessage.FromUtf8String(
                "payload",
                contentType: " ",
                traceState: "ts=1",
                headers: new Dictionary<string, string>(StringComparer.Ordinal)
                {
                    ["x-a"] = "1",
                    [" "] = "skip",
                }),
            ct);
        captured!.Properties.ContentType.Should().Be("application/json");
        captured.ApplicationProperties["x-a"].Should().Be("1");
        captured.ApplicationProperties[MessagingHeaderNames.TraceState].Should().Be("ts=1");

        Func<Task> disposedPubAct;
        await using (var temp = new RabbitMqStreamsMessagePublisher(
                         "rmqs-pdisp",
                         "orders",
                         (
                             _,
                             _) => Task.FromResult(ConfirmationStatus.Confirmed)))
        {
            disposedPubAct = async () => await temp.PublishAsync(OutboundMessage.FromUtf8String("x"), ct);
        }

        await disposedPubAct.Should().ThrowAsync<ObjectDisposedException>();

        var offsets = new List<ulong>();
        await using var source = new RabbitMqStreamsMessageSource(
            "rmqs-sedge",
            "orders",
            "worker",
            (
                off,
                _) =>
            {
                offsets.Add(off);
                return Task.CompletedTask;
            });

        (await source.ReceiveAsync(0, TimeSpan.FromMilliseconds(20), ct)).Should().BeEmpty();
        (await source.ReceiveAsync(1, TimeSpan.FromMilliseconds(20), ct)).Should().BeEmpty();

        await source.EnqueueForTestingAsync(
            offset: 55UL,
            body: Encoding.UTF8.GetBytes("body"),
            applicationProperties: new Dictionary<string, object>(StringComparer.OrdinalIgnoreCase)
            {
                [MessagingHeaderNames.MessageId] = "hdr-mid",
                [MessagingHeaderNames.TraceState] = "ts=5",
            },
            cancellationToken: ct);
        await source.EnqueueForTestingAsync(
            offset: 56UL,
            body: Encoding.UTF8.GetBytes("body2"),
            cancellationToken: ct);

        var leases = await source.ReceiveAsync(2, TimeSpan.FromSeconds(1), ct);
        leases.Should().HaveCount(2);
        var lease = leases[0];
        lease.DeliveryId.Should().Be("hdr-mid");
        lease.MessageId.Should().Be("hdr-mid");
        lease.TraceState.Should().Be("ts=5");
        leases[1].DeliveryId.Should().Be("orders@56");
        leases[1].MessageId.Should().BeNull();
        await lease.CompleteAsync(ct);
        await lease.DeadLetterAsync("poison", cancellationToken: ct);
        offsets.Should().Equal(55UL, 55UL);
        await lease.DisposeAsync();
        await leases[1].DisposeAsync();

        Func<Task> disposedSrcAct;
        await using (var temp = new RabbitMqStreamsMessageSource(
                         "rmqs-sdisp",
                         "orders",
                         "worker",
                         (
                             _,
                             _) => Task.CompletedTask))
        {
            disposedSrcAct = async () => _ = await temp.ReceiveAsync(1, TimeSpan.FromMilliseconds(20), ct);
        }

        await disposedSrcAct.Should().ThrowAsync<ObjectDisposedException>();
    }

    [Fact]
    public async Task ServiceCollectionExtensionsRegisterAllOverloadsAsync()
    {
        var config = new ConfigurationBuilder()
            .AddInMemoryCollection(
                new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase)
                {
                    ["Messaging:RabbitMqStreams:Sources:0:SourceName"] = "rmqs-src-cfg",
                    ["Messaging:RabbitMqStreams:Sources:0:Stream"] = "s-1",
                    ["Messaging:RabbitMqStreams:Publishers:0:PublisherName"] = "rmqs-pub-cfg",
                    ["Messaging:RabbitMqStreams:Publishers:0:Stream"] = "s-2",
                })
            .Build();

        var services = new ServiceCollection();
        services.AddRabbitMqStreamsMessageSource(
            new RabbitMqStreamsSourceOptions
            {
                SourceName = "rmqs-src-direct",
                Stream = "s-3",
            });
        services.AddRabbitMqStreamsMessageSource(opt =>
        {
            opt.SourceName = "rmqs-src-action";
            opt.Stream = "s-4";
        });
        services.AddRabbitMqStreamsMessagePublisher(
            new RabbitMqStreamsPublisherOptions
            {
                PublisherName = "rmqs-pub-direct",
                Stream = "s-5",
            });
        services.AddRabbitMqStreamsMessagePublisher(opt =>
        {
            opt.PublisherName = "rmqs-pub-action";
            opt.Stream = "s-6";
        });
        services.AddMessagingRabbitMqStreams(config);

        await using var provider = services.BuildServiceProvider();
        provider.GetServices<IMessageSource>().Should().HaveCount(3);
        provider.GetServices<IMessagePublisher>().Should().HaveCount(3);
    }
}
