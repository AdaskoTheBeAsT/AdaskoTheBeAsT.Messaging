using System;
using System.Collections.Generic;
using System.IO;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using AwesomeAssertions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Moq;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;
using Xunit;

namespace AdaskoTheBeAsT.Messaging.RabbitMq.Test;

public sealed class RabbitMqAdditionalTests
{
    [Fact]
    public async Task OptionsConnectionHelperAndConstructorsCoverAllBranchesAsync()
    {
        RabbitMqProvidersOptions.SectionName.Should().Be("Messaging:RabbitMq");
        var providerOpts = new RabbitMqProvidersOptions();
        providerOpts.Sources.Should().BeEmpty();
        providerOpts.Publishers.Should().BeEmpty();

        var pubDefaults = new RabbitMqPublisherOptions();
        pubDefaults.HostName.Should().Be("localhost");
        pubDefaults.Port.Should().Be(5672);
        pubDefaults.VirtualHost.Should().Be("/");
        pubDefaults.ExchangeType.Should().Be("topic");
        pubDefaults.DurableExchange.Should().BeTrue();
        pubDefaults.PersistentMessages.Should().BeTrue();
        pubDefaults.EnablePublisherConfirms.Should().BeTrue();

        var srcDefaults = new RabbitMqSourceOptions();
        srcDefaults.SourceName.Should().Be("rabbitmq");
        srcDefaults.DurableQueue.Should().BeTrue();
        srcDefaults.PrefetchCount.Should().Be(16);

        var uriFactory = RabbitMqConnectionHelper.CreateFactory(
            "amqp://user:pass@broker.local:5672/vh",
            hostName: string.Empty,
            port: 0,
            virtualHost: string.Empty,
            userName: string.Empty,
            password: string.Empty,
            useTls: false,
            clientProvidedName: " custom-client ");
        uriFactory.Uri.Should().Be(new Uri("amqp://user:pass@broker.local:5672/vh"));
        uriFactory.ClientProvidedName.Should().Be("custom-client");

        var tlsFactory = RabbitMqConnectionHelper.CreateFactory(
            connectionString: null,
            hostName: " rmq.local ",
            port: 0,
            virtualHost: " ",
            userName: "u",
            password: "p",
            useTls: true,
            clientProvidedName: null);
        tlsFactory.HostName.Should().Be("rmq.local");
        tlsFactory.Port.Should().Be(AmqpTcpEndpoint.DefaultAmqpSslPort);
        tlsFactory.VirtualHost.Should().Be("/");
        tlsFactory.Ssl.Enabled.Should().BeTrue();
        tlsFactory.Ssl.ServerName.Should().Be("rmq.local");
        tlsFactory.ClientProvidedName.Should().Be("AdaskoTheBeAsT.Messaging");

        var plainFactory = RabbitMqConnectionHelper.CreateFactory(
            connectionString: null,
            hostName: " ",
            port: 5673,
            virtualHost: " /app ",
            userName: "u",
            password: "p",
            useTls: false,
            clientProvidedName: null);
        plainFactory.HostName.Should().Be("localhost");
        plainFactory.Port.Should().Be(5673);
        plainFactory.VirtualHost.Should().Be("/app");

        RabbitMqConnectionHelper.ExtractHeaders(headers: null).Should().BeEmpty();
        var extracted = RabbitMqConnectionHelper.ExtractHeaders(
            new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                [" "] = "ignored",
                ["nil"] = null,
                ["blank"] = "  ",
                ["str"] = " v1 ",
                ["bytes"] = Encoding.UTF8.GetBytes("v2"),
                ["mem"] = new ReadOnlyMemory<byte>(Encoding.UTF8.GetBytes("v3")),
                ["num"] = 42,
            });
        extracted.Should().HaveCount(4);
        extracted["str"].Should().Be("v1");
        extracted["bytes"].Should().Be("v2");
        extracted["mem"].Should().Be("v3");
        extracted["num"].Should().Be("42");

        RabbitMqConnectionHelper.ResolveDeliveryCount(headers: null, redelivered: false).Should().Be(1);
        RabbitMqConnectionHelper.ResolveDeliveryCount(headers: null, redelivered: true).Should().Be(2);
        RabbitMqConnectionHelper
            .ResolveDeliveryCount(
                new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["x-delivery-count"] = 3,
                },
                redelivered: false)
            .Should()
            .Be(4);
        RabbitMqConnectionHelper
            .ResolveDeliveryCount(
                new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["x-delivery-count"] = (short)2,
                },
                redelivered: false)
            .Should()
            .Be(3);
        RabbitMqConnectionHelper
            .ResolveDeliveryCount(
                new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["x-delivery-count"] = (byte)1,
                },
                redelivered: false)
            .Should()
            .Be(2);
        RabbitMqConnectionHelper
            .ResolveDeliveryCount(
                new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["x-delivery-count"] = 5UL,
                },
                redelivered: false)
            .Should()
            .Be(6);
        RabbitMqConnectionHelper
            .ResolveDeliveryCount(
                new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["x-delivery-count"] = "bad",
                },
                redelivered: true)
            .Should()
            .Be(2);

        RabbitMqConnectionHelper.IsTransientException(new SocketException()).Should().BeTrue();
        RabbitMqConnectionHelper.IsTransientException(new IOException("io")).Should().BeTrue();
        RabbitMqConnectionHelper.IsTransientException(new TimeoutException()).Should().BeTrue();
        RabbitMqConnectionHelper.IsTransientException(new InvalidOperationException()).Should().BeFalse();

        // Publisher constructor validation
        var missingPubName = () => new RabbitMqMessagePublisher(
            new RabbitMqPublisherOptions
            {
                Exchange = "ex",
            });
        missingPubName.Should().Throw<ArgumentException>();

        var missingPubHost = () => new RabbitMqMessagePublisher(
            new RabbitMqPublisherOptions
            {
                PublisherName = "p",
                HostName = " ",
                Exchange = "ex",
            });
        missingPubHost.Should().Throw<ArgumentException>();

        var missingPubTarget = () => new RabbitMqMessagePublisher(
            new RabbitMqPublisherOptions
            {
                PublisherName = "p",
            });
        missingPubTarget.Should().Throw<ArgumentException>();

        var channelMock = new Mock<IChannel>(MockBehavior.Strict).Object;
        var missingInjectedTarget = () => new RabbitMqMessagePublisher("p", string.Empty, string.Empty, channelMock);
        missingInjectedTarget.Should().Throw<ArgumentException>();

        await using (var validPub = new RabbitMqMessagePublisher(
                         new RabbitMqPublisherOptions
                         {
                             PublisherName = " rmq-p ",
                             Exchange = "events",
                             RoutingKey = "rk",
                             ExchangeType = " ",
                         }))
        {
            validPub.PublisherName.Should().Be("rmq-p");
        }

        // Source constructor validation
        var missingSrcName = () => new RabbitMqMessageSource(
            new RabbitMqSourceOptions
            {
                SourceName = " ",
                QueueName = "q",
            });
        missingSrcName.Should().Throw<ArgumentException>();

        var missingSrcQueue = () => new RabbitMqMessageSource(
            new RabbitMqSourceOptions
            {
                SourceName = "s",
            });
        missingSrcQueue.Should().Throw<ArgumentException>();

        var missingSrcHost = () => new RabbitMqMessageSource(
            new RabbitMqSourceOptions
            {
                SourceName = "s",
                QueueName = "q",
                HostName = " ",
            });
        missingSrcHost.Should().Throw<ArgumentException>();

        await using var validSrc = new RabbitMqMessageSource(
            new RabbitMqSourceOptions
            {
                SourceName = " rmq-s ",
                QueueName = "orders",
                PrefetchCount = 0,
            });
        validSrc.SourceName.Should().Be("rmq-s");
    }

    [Fact]
    public async Task PublisherCoversRoutingFallbacksTransientDeliveryModeHeadersAndDisposalAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        string? capturedRk = null;
        BasicProperties? capturedProps = null;

        var channel = new Mock<IChannel>(MockBehavior.Strict);
        channel
            .Setup(c => c.BasicPublishAsync(
                "events",
                It.IsAny<string>(),
                mandatory: false,
                It.IsAny<BasicProperties>(),
                It.IsAny<ReadOnlyMemory<byte>>(),
                ct))
            .Callback<string, string, bool, BasicProperties, ReadOnlyMemory<byte>, CancellationToken>((
                _,
                rk,
                _,
                props,
                _,
                _) =>
            {
                capturedRk = rk;
                capturedProps = props;
            })
            .Returns(ValueTask.CompletedTask);

        await using var fixedRkPub = new RabbitMqMessagePublisher(
            "rmq-fixed",
            "events",
            "fixed.rk",
            channel.Object,
            persistentMessages: false);
        await fixedRkPub.PublishAsync(
            OutboundMessage.FromUtf8String(
                "body",
                contentType: " ",
                traceState: "ts=1",
                headers: new Dictionary<string, string>(StringComparer.Ordinal)
                {
                    ["x-h"] = "v",
                    [" "] = "skip",
                }),
            ct);
        capturedRk.Should().Be("fixed.rk");
        capturedProps!.DeliveryMode.Should().Be(DeliveryModes.Transient);
        capturedProps.ContentType.Should().Be("application/json");
        capturedProps.Headers!["x-h"].Should().Be("v");
        capturedProps.Headers[MessagingHeaderNames.TraceState].Should().Be("ts=1");

        await using var fallbackPub = new RabbitMqMessagePublisher("rmq-fb", "events", string.Empty, channel.Object);
        await fallbackPub.PublishAsync(OutboundMessage.FromUtf8String("body", subject: "sub.rk"), ct);
        capturedRk.Should().Be("sub.rk");

        await fallbackPub.PublishAsync(OutboundMessage.FromUtf8String("body"), ct);
        capturedRk.Should().BeEmpty();

        Func<Task> disposedAct;
        await using (var temp = new RabbitMqMessagePublisher("rmq-disp", "events", "rk", channel.Object))
        {
            disposedAct = async () => await temp.PublishAsync(OutboundMessage.FromUtf8String("x"), ct);
        }

        await disposedAct.Should().ThrowAsync<ObjectDisposedException>();
    }

    [Fact]
    public async Task SourceCoversZeroMaxAbandonDeadLetterWithoutDlxTransientErrorsAndDisposalAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        AsyncEventingBasicConsumer? capturedConsumer = null;

        var channel = new Mock<IChannel>(MockBehavior.Strict);
        channel.SetupGet(c => c.IsOpen).Returns(value: true);
        channel.Setup(c => c.BasicQosAsync(0, 16, global: false, ct)).Returns(Task.CompletedTask);
        channel
            .Setup(c => c.BasicConsumeAsync(
                "q-no-dlx",
                autoAck: false,
                It.IsAny<string>(),
                It.IsAny<bool>(),
                It.IsAny<bool>(),
                It.IsAny<IDictionary<string, object?>?>(),
                It.IsAny<IAsyncBasicConsumer>(),
                ct))
            .Callback<string, bool, string, bool, bool, IDictionary<string, object?>?, IAsyncBasicConsumer,
                CancellationToken>((
                _,
                _,
                _,
                _,
                _,
                _,
                consumer,
                _) => capturedConsumer = consumer as AsyncEventingBasicConsumer)
            .ReturnsAsync("ctag-2");
        channel.Setup(c => c.BasicNackAsync(21UL, multiple: false, requeue: true, ct)).Returns(ValueTask.CompletedTask);
        channel.Setup(c => c.BasicNackAsync(21UL, multiple: false, requeue: false, ct))
            .Returns(ValueTask.CompletedTask);
        channel
            .Setup(c => c.BasicCancelAsync("ctag-2", noWait: false, It.IsAny<CancellationToken>()))
            .ThrowsAsync(new AlreadyClosedException(new ShutdownEventArgs(ShutdownInitiator.Peer, 320, "closed")));

        await using var source = new RabbitMqMessageSource("rmq-nodlx", "q-no-dlx", channel.Object, prefetchCount: 0);
        (await source.ReceiveAsync(0, TimeSpan.FromMilliseconds(20), ct)).Should().BeEmpty();
        (await source.ReceiveAsync(1, TimeSpan.FromMilliseconds(20), ct)).Should().BeEmpty();

        await capturedConsumer!.HandleBasicDeliverAsync(
            "ctag-2",
            21UL,
            redelivered: false,
            exchange: "ex",
            routingKey: "rk",
            properties: new BasicProperties(),
            body: Encoding.UTF8.GetBytes("hi"),
            cancellationToken: ct);

        var leases = await source.ReceiveAsync(1, TimeSpan.FromSeconds(1), ct);
        leases.Should().ContainSingle();
        var lease = leases[0];
        await lease.AbandonAsync(cancellationToken: ct);
        await lease.DeadLetterAsync("poison", cancellationToken: ct);

        var closedEx = new AlreadyClosedException(new ShutdownEventArgs(ShutdownInitiator.Peer, 320, "closed"));
        channel.Setup(c => c.BasicAckAsync(21UL, multiple: false, ct)).ThrowsAsync(closedEx);
        var ackTransient = async () => await lease.CompleteAsync(ct);
        await ackTransient.Should().ThrowAsync<TransientBrokerException>();

        channel.Setup(c => c.BasicNackAsync(21UL, multiple: false, requeue: true, ct)).ThrowsAsync(closedEx);
        var nackTransient = async () => await lease.AbandonAsync(cancellationToken: ct);
        await nackTransient.Should().ThrowAsync<TransientBrokerException>();
        await lease.DisposeAsync();

        // Transient error during consumer initialization
        var brokenChannel = new Mock<IChannel>(MockBehavior.Strict);
        brokenChannel.SetupGet(c => c.IsOpen).Returns(value: false);
        brokenChannel.Setup(c => c.BasicQosAsync(0, 16, global: false, ct)).ThrowsAsync(closedEx);
        await using var brokenSrc = new RabbitMqMessageSource("rmq-broken", "q-err", brokenChannel.Object);
        var initTransient = async () => await brokenSrc.ReceiveAsync(1, TimeSpan.FromMilliseconds(20), ct);
        await initTransient.Should().ThrowAsync<TransientBrokerException>();

        // DLX fallback routing key (uses queueName) + transient error on DLX publish
        AsyncEventingBasicConsumer? dlxConsumer = null;
        var dlxChannel = new Mock<IChannel>(MockBehavior.Strict);
        dlxChannel.SetupGet(c => c.IsOpen).Returns(value: true);
        dlxChannel.Setup(c => c.BasicQosAsync(0, 16, global: false, ct)).Returns(Task.CompletedTask);
        dlxChannel
            .Setup(c => c.BasicConsumeAsync(
                "q-dlx",
                autoAck: false,
                It.IsAny<string>(),
                It.IsAny<bool>(),
                It.IsAny<bool>(),
                It.IsAny<IDictionary<string, object?>?>(),
                It.IsAny<IAsyncBasicConsumer>(),
                ct))
            .Callback<string, bool, string, bool, bool, IDictionary<string, object?>?, IAsyncBasicConsumer,
                CancellationToken>((
                _,
                _,
                _,
                _,
                _,
                _,
                consumer,
                _) => dlxConsumer = consumer as AsyncEventingBasicConsumer)
            .ReturnsAsync("ctag-dlx");
        dlxChannel
            .Setup(c => c.BasicPublishAsync(
                "dlx-ex",
                "q-dlx",
                mandatory: false,
                It.IsAny<BasicProperties>(),
                It.IsAny<ReadOnlyMemory<byte>>(),
                ct))
            .ThrowsAsync(closedEx);
        dlxChannel
            .Setup(c => c.BasicCancelAsync("ctag-dlx", noWait: false, It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);

        await using var dlxSource = new RabbitMqMessageSource(
            "rmq-dlx",
            "q-dlx",
            dlxChannel.Object,
            deadLetterExchange: "dlx-ex");
        _ = await dlxSource.ReceiveAsync(1, TimeSpan.FromMilliseconds(20), ct);
        await dlxConsumer!.HandleBasicDeliverAsync(
            "ctag-dlx",
            31UL,
            redelivered: false,
            exchange: "ex",
            routingKey: "rk",
            properties: new BasicProperties(),
            body: Encoding.UTF8.GetBytes("bad"),
            cancellationToken: ct);
        var dlxLeases = await dlxSource.ReceiveAsync(1, TimeSpan.FromSeconds(1), ct);
        var dlxTransient = async () => await dlxLeases[0].DeadLetterAsync("reason", "desc", ct);
        await dlxTransient.Should().ThrowAsync<TransientBrokerException>();
        await dlxLeases[0].DisposeAsync();

        Func<Task> disposedAct;
        await using (var temp = new RabbitMqMessageSource("rmq-disp", "q", brokenChannel.Object))
        {
            disposedAct = async () => _ = await temp.ReceiveAsync(1, TimeSpan.FromMilliseconds(20), ct);
        }

        await disposedAct.Should().ThrowAsync<ObjectDisposedException>();
    }

    [Fact]
    public async Task ServiceCollectionExtensionsRegisterAllOverloadsAsync()
    {
        var config = new ConfigurationBuilder()
            .AddInMemoryCollection(
                new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase)
                {
                    ["Messaging:RabbitMq:Sources:0:SourceName"] = "rmq-src-cfg",
                    ["Messaging:RabbitMq:Sources:0:QueueName"] = "q-1",
                    ["Messaging:RabbitMq:Publishers:0:PublisherName"] = "rmq-pub-cfg",
                    ["Messaging:RabbitMq:Publishers:0:Exchange"] = "ex-1",
                })
            .Build();

        var services = new ServiceCollection();
        services.AddRabbitMqMessageSource(
            new RabbitMqSourceOptions
            {
                SourceName = "rmq-src-direct",
                QueueName = "q-2",
            });
        services.AddRabbitMqMessageSource(opt =>
        {
            opt.SourceName = "rmq-src-action";
            opt.QueueName = "q-3";
        });
        services.AddRabbitMqMessagePublisher(
            new RabbitMqPublisherOptions
            {
                PublisherName = "rmq-pub-direct",
                Exchange = "ex-2",
            });
        services.AddRabbitMqMessagePublisher(opt =>
        {
            opt.PublisherName = "rmq-pub-action";
            opt.Exchange = "ex-3";
        });
        services.AddMessagingRabbitMq(config);

        await using var provider = services.BuildServiceProvider();
        provider.GetServices<IMessageSource>().Should().HaveCount(3);
        provider.GetServices<IMessagePublisher>().Should().HaveCount(3);
    }
}
