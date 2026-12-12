using System;
using System.Collections.Generic;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using AwesomeAssertions;
using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Moq;
using Xunit;

namespace AdaskoTheBeAsT.Messaging.Kafka.Test;

public sealed class KafkaAdditionalTests
{
    [Fact]
    public void OptionsConfigHelperAndErrorClassificationCoverAllBranches()
    {
        KafkaProvidersOptions.SectionName.Should().Be("Messaging:Kafka");
        var providerOpts = new KafkaProvidersOptions();
        providerOpts.Sources.Should().BeEmpty();
        providerOpts.Publishers.Should().BeEmpty();

        var pubOpts = new KafkaPublisherOptions
        {
            PublisherName = "k-pub",
            BootstrapServers = " localhost:9092 ",
            Topic = "events",
            MessageTimeoutMs = 100,
            SecurityProtocol = SecurityProtocol.SaslSsl,
            SaslMechanism = SaslMechanism.ScramSha256,
            SaslUsername = " user ",
            SaslPassword = "secret",
            SslCaLocation = " /etc/ssl/ca.pem ",
        };
        pubOpts.AdditionalConfig["compression.type"] = "lz4";
        pubOpts.AdditionalConfig[" "] = "ignored";

        var prodCfg = KafkaConfigHelper.BuildProducerConfig(pubOpts);
        prodCfg.BootstrapServers.Should().Be("localhost:9092");
        prodCfg.MessageTimeoutMs.Should().Be(1_000);
        prodCfg.SecurityProtocol.Should().Be(SecurityProtocol.SaslSsl);
        prodCfg.SaslMechanism.Should().Be(SaslMechanism.ScramSha256);
        prodCfg.SaslUsername.Should().Be("user");
        prodCfg.SaslPassword.Should().Be("secret");
        prodCfg.SslCaLocation.Should().Be("/etc/ssl/ca.pem");
        prodCfg.Get("compression.type").Should().Be("lz4");

        var srcOpts = new KafkaSourceOptions
        {
            SourceName = "k-src",
            BootstrapServers = " localhost:9092 ",
            Topic = "jobs",
            GroupId = " grp-1 ",
            MaxPollIntervalMs = 1_000,
            SessionTimeoutMs = 1_000,
            SecurityProtocol = SecurityProtocol.Ssl,
            SslCaLocation = " /ca.pem ",
        };
        srcOpts.AdditionalConfig["client.id"] = "c1";

        var consCfg = KafkaConfigHelper.BuildConsumerConfig(srcOpts);
        consCfg.BootstrapServers.Should().Be("localhost:9092");
        consCfg.GroupId.Should().Be("grp-1");
        consCfg.MaxPollIntervalMs.Should().Be(10_000);
        consCfg.SessionTimeoutMs.Should().Be(6_000);
        consCfg.EnableAutoCommit.Should().BeFalse();
        consCfg.EnableAutoOffsetStore.Should().BeFalse();
        consCfg.Get("client.id").Should().Be("c1");

        var dlqCfg = KafkaConfigHelper.BuildDeadLetterProducerConfig(srcOpts);
        dlqCfg.BootstrapServers.Should().Be("localhost:9092");
        dlqCfg.Acks.Should().Be(Acks.All);
        dlqCfg.EnableIdempotence.Should().BeTrue();

        KafkaConfigHelper.ExtractHeaders(headers: null).Should().BeEmpty();
        KafkaConfigHelper.ExtractHeaders([]).Should().BeEmpty();

        var mixedHeaders = new Headers
        {
            {
                "empty", []
            },
            {
                "blank", Encoding.UTF8.GetBytes("   ")
            },
            {
                "valid", Encoding.UTF8.GetBytes(" ok ")
            },
        };
        var extracted = KafkaConfigHelper.ExtractHeaders(mixedHeaders);
        extracted.Should().ContainSingle();
        extracted["valid"].Should().Be("ok");

        KafkaConfigHelper.IsTransientError(new Error(ErrorCode.Local_MsgTimedOut, "timeout")).Should().BeTrue();
        KafkaConfigHelper.IsTransientError(new Error(ErrorCode.Local_Fatal, "fatal", isFatal: true)).Should().BeFalse();
        KafkaConfigHelper.IsTransientError(new Error(ErrorCode.TopicAuthorizationFailed, "denied")).Should().BeFalse();
        KafkaConfigHelper.IsTransientError(new Error(ErrorCode.GroupAuthorizationFailed, "denied")).Should().BeFalse();
        KafkaConfigHelper.IsTransientError(new Error(ErrorCode.ClusterAuthorizationFailed, "denied"))
            .Should()
            .BeFalse();
        KafkaConfigHelper.IsTransientError(new Error(ErrorCode.SaslAuthenticationFailed, "denied")).Should().BeFalse();
        KafkaConfigHelper.IsTransientError(new Error(ErrorCode.InvalidConfig, "bad")).Should().BeFalse();
    }

    [Fact]
    public void ConstructorsValidateOptionsAndBuildLocalClients()
    {
        var missingPubName = () => new KafkaMessagePublisher(
            new KafkaPublisherOptions
            {
                BootstrapServers = "localhost:9092",
                Topic = "t",
            });
        missingPubName.Should().Throw<ArgumentException>();

        var missingPubServers = () => new KafkaMessagePublisher(
            new KafkaPublisherOptions
            {
                PublisherName = "p",
                Topic = "t",
            });
        missingPubServers.Should().Throw<ArgumentException>();

        var missingPubTopic = () => new KafkaMessagePublisher(
            new KafkaPublisherOptions
            {
                PublisherName = "p",
                BootstrapServers = "localhost:9092",
            });
        missingPubTopic.Should().Throw<ArgumentException>();

        using (var localPub = new KafkaMessagePublisher(
                   new KafkaPublisherOptions
                   {
                       PublisherName = " k-local-pub ",
                       BootstrapServers = "127.0.0.1:9092",
                       Topic = "events",
                   }))
        {
            localPub.PublisherName.Should().Be("k-local-pub");
        }

        var missingSrcName = () => new KafkaMessageSource(
            new KafkaSourceOptions
            {
                SourceName = " ",
                BootstrapServers = "localhost:9092",
                Topic = "t",
                GroupId = "g",
            });
        missingSrcName.Should().Throw<ArgumentException>();

        var missingSrcServers = () => new KafkaMessageSource(
            new KafkaSourceOptions
            {
                SourceName = "s",
                Topic = "t",
                GroupId = "g",
            });
        missingSrcServers.Should().Throw<ArgumentException>();

        var missingSrcTopic = () => new KafkaMessageSource(
            new KafkaSourceOptions
            {
                SourceName = "s",
                BootstrapServers = "localhost:9092",
                GroupId = "g",
            });
        missingSrcTopic.Should().Throw<ArgumentException>();

        var missingSrcGroup = () => new KafkaMessageSource(
            new KafkaSourceOptions
            {
                SourceName = "s",
                BootstrapServers = "localhost:9092",
                Topic = "t",
                GroupId = " ",
            });
        missingSrcGroup.Should().Throw<ArgumentException>();

        using var localSrc = new KafkaMessageSource(
            new KafkaSourceOptions
            {
                SourceName = " k-local-src ",
                BootstrapServers = "127.0.0.1:9092",
                Topic = "events",
                GroupId = "grp",
                DeadLetterTopic = "events-dlq",
            });
        localSrc.SourceName.Should().Be("k-local-src");
    }

    [Fact]
    public async Task PublisherCoversKeyFallbacksErrorsAndDisposalAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        Message<string, byte[]>? lastSent = null;
        var producer = new Mock<IProducer<string, byte[]>>(MockBehavior.Strict);
        producer
            .Setup(p => p.ProduceAsync("events", It.IsAny<Message<string, byte[]>>(), ct))
            .Callback<string, Message<string, byte[]>, CancellationToken>((
                _,
                m,
                _) => lastSent = m)
            .ReturnsAsync(new DeliveryResult<string, byte[]>());

        using var pub = new KafkaMessagePublisher("k-out", "events", producer.Object);

        await pub.PublishAsync(
            OutboundMessage.FromUtf8String(
                "b1",
                correlationId: "corr-1",
                subject: "sub-1",
                contentType: "text/plain",
                traceState: "ts=1"),
            ct);
        lastSent!.Key.Should().Be("corr-1");
        var headers = KafkaConfigHelper.ExtractHeaders(lastSent.Headers);
        headers[MessagingHeaderNames.Subject].Should().Be("sub-1");
        headers[MessagingHeaderNames.ContentType].Should().Be("text/plain");
        headers[MessagingHeaderNames.TraceState].Should().Be("ts=1");

        await pub.PublishAsync(OutboundMessage.FromUtf8String("b2", messageId: "mid-2"), ct);
        lastSent.Key.Should().Be("mid-2");

        await pub.PublishAsync(OutboundMessage.FromUtf8String("b3"), ct);
        lastSent.Key.Should().BeEmpty();

        producer
            .Setup(p => p.ProduceAsync("events", It.IsAny<Message<string, byte[]>>(), ct))
            .ThrowsAsync(new KafkaException(new Error(ErrorCode.BrokerNotAvailable, "down")));
        var transientKafka = async () => await pub.PublishAsync(OutboundMessage.FromUtf8String("b4"), ct);
        await transientKafka.Should().ThrowAsync<TransientBrokerException>();

        producer
            .Setup(p => p.ProduceAsync("events", It.IsAny<Message<string, byte[]>>(), ct))
            .ThrowsAsync(
                new ProduceException<string, byte[]>(
                    new Error(ErrorCode.TopicAuthorizationFailed, "denied"),
                    new DeliveryResult<string, byte[]>()));
        var permAct = async () => await pub.PublishAsync(OutboundMessage.FromUtf8String("b5"), ct);
        await permAct.Should().ThrowAsync<ProduceException<string, byte[]>>();

        Func<Task> disposedAct;
        using (var temp = new KafkaMessagePublisher("k-disp", "events", producer.Object))
        {
            disposedAct = async () => await temp.PublishAsync(OutboundMessage.FromUtf8String("x"), ct);
        }

        await disposedAct.Should().ThrowAsync<ObjectDisposedException>();
    }

    [Fact]
    public async Task SourceCoversZeroMaxEofCompleteWithoutDlqTransientErrorsAndDisposalAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var eofResult = new ConsumeResult<string, byte[]>
        {
            Topic = "jobs",
            Partition = new Partition(0),
            Offset = new Offset(1),
            IsPartitionEOF = true,
        };
        var msgResult = new ConsumeResult<string, byte[]>
        {
            Topic = "jobs",
            Partition = new Partition(1),
            Offset = new Offset(42),
            Message = new Message<string, byte[]>
            {
                Key = " ",
                Value = null!,
            },
        };

        var step = 0;
        var consumer = new Mock<IConsumer<string, byte[]>>(MockBehavior.Strict);
        consumer
            .Setup(c => c.Consume(It.IsAny<TimeSpan>()))
            .Returns(() =>
            {
                step++;
                return step switch
                {
                    1 => eofResult,
                    2 => msgResult,
                    _ => null!,
                };
            });
        consumer.Setup(c => c.Commit(msgResult));

        using var source = new KafkaMessageSource("k-edge", consumer.Object);
        (await source.ReceiveAsync(0, TimeSpan.FromMilliseconds(20), ct)).Should().BeEmpty();

        var leases = await source.ReceiveAsync(2, TimeSpan.FromMilliseconds(50), ct);
        leases.Should().ContainSingle();
        var lease = leases[0];
        lease.DeliveryId.Should().Be("jobs[1]@42");
        lease.Body.Length.Should().Be(0);
        lease.PartitionKey.Should().BeNull();
        await lease.CompleteAsync(ct);

        // DeadLetter without DLQ producer still commits offset
        await lease.DeadLetterAsync("bad", cancellationToken: ct);
        consumer.Verify(c => c.Commit(msgResult), Times.Exactly(2));

        // Transient errors on Commit, Seek, and Consume
        var transientErr = new Error(ErrorCode.BrokerNotAvailable, "down");
        consumer.Setup(c => c.Commit(msgResult)).Throws(new KafkaException(transientErr));
        var commitTransient = async () => await lease.CompleteAsync(ct);
        await commitTransient.Should().ThrowAsync<TransientBrokerException>();

        consumer.Setup(c => c.Seek(msgResult.TopicPartitionOffset)).Throws(new KafkaException(transientErr));
        var seekTransient = async () => await lease.AbandonAsync(cancellationToken: ct);
        await seekTransient.Should().ThrowAsync<TransientBrokerException>();

        consumer
            .Setup(c => c.Consume(It.IsAny<TimeSpan>()))
            .Throws(new ConsumeException(new ConsumeResult<byte[], byte[]>(), transientErr));
        var consumeTransient = async () => await source.ReceiveAsync(1, TimeSpan.FromMilliseconds(50), ct);
        await consumeTransient.Should().ThrowAsync<TransientBrokerException>();

        consumer.Setup(c => c.Consume(It.IsAny<TimeSpan>())).Throws(new KafkaException(transientErr));
        var kafkaTransient = async () => await source.ReceiveAsync(1, TimeSpan.FromMilliseconds(50), ct);
        await kafkaTransient.Should().ThrowAsync<TransientBrokerException>();

        // DLQ producer transient ProduceException and KafkaException
        var dlqStep = 0;
        var dlqConsumer = new Mock<IConsumer<string, byte[]>>(MockBehavior.Strict);
        dlqConsumer.Setup(c => c.Consume(It.IsAny<TimeSpan>())).Returns(() => dlqStep++ == 0 ? msgResult : null!);
        var dlqProducer = new Mock<IProducer<string, byte[]>>(MockBehavior.Strict);
        dlqProducer
            .Setup(p => p.ProduceAsync("jobs-dlq", It.IsAny<Message<string, byte[]>>(), ct))
            .ThrowsAsync(
                new ProduceException<string, byte[]>(
                    transientErr,
                    new DeliveryResult<string, byte[]>()));

        using var dlqSource = new KafkaMessageSource("k-dlq", dlqConsumer.Object, "jobs-dlq", dlqProducer.Object);
        var dlqLeases = await dlqSource.ReceiveAsync(1, TimeSpan.FromMilliseconds(50), ct);
        var dlqProduceTransient = async () => await dlqLeases[0].DeadLetterAsync("bad", "desc", ct);
        await dlqProduceTransient.Should().ThrowAsync<TransientBrokerException>();

        dlqProducer
            .Setup(p => p.ProduceAsync("jobs-dlq", It.IsAny<Message<string, byte[]>>(), ct))
            .ThrowsAsync(new KafkaException(transientErr));
        var dlqKafkaTransient = async () => await dlqLeases[0].DeadLetterAsync("bad", "desc", ct);
        await dlqKafkaTransient.Should().ThrowAsync<TransientBrokerException>();

        await lease.DisposeAsync();
        await dlqLeases[0].DisposeAsync();

        Func<Task> disposedAct;
        using (var temp = new KafkaMessageSource("k-disp", consumer.Object))
        {
            disposedAct = async () => _ = await temp.ReceiveAsync(1, TimeSpan.FromMilliseconds(20), ct);
        }

        await disposedAct.Should().ThrowAsync<ObjectDisposedException>();
    }

    [Fact]
    public void ServiceCollectionExtensionsRegisterAllOverloads()
    {
        var config = new ConfigurationBuilder()
            .AddInMemoryCollection(
                new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase)
                {
                    ["Messaging:Kafka:Sources:0:SourceName"] = "k-src-cfg",
                    ["Messaging:Kafka:Sources:0:BootstrapServers"] = "127.0.0.1:9092",
                    ["Messaging:Kafka:Sources:0:Topic"] = "t1",
                    ["Messaging:Kafka:Sources:0:GroupId"] = "g1",
                    ["Messaging:Kafka:Publishers:0:PublisherName"] = "k-pub-cfg",
                    ["Messaging:Kafka:Publishers:0:BootstrapServers"] = "127.0.0.1:9092",
                    ["Messaging:Kafka:Publishers:0:Topic"] = "t2",
                })
            .Build();

        var services = new ServiceCollection();
        services.AddKafkaMessageSource(
            new KafkaSourceOptions
            {
                SourceName = "k-src-direct",
                BootstrapServers = "127.0.0.1:9092",
                Topic = "t3",
                GroupId = "g2",
            });
        services.AddKafkaMessageSource(opt =>
        {
            opt.SourceName = "k-src-action";
            opt.BootstrapServers = "127.0.0.1:9092";
            opt.Topic = "t4";
            opt.GroupId = "g3";
        });
        services.AddKafkaMessagePublisher(
            new KafkaPublisherOptions
            {
                PublisherName = "k-pub-direct",
                BootstrapServers = "127.0.0.1:9092",
                Topic = "t5",
            });
        services.AddKafkaMessagePublisher(opt =>
        {
            opt.PublisherName = "k-pub-action";
            opt.BootstrapServers = "127.0.0.1:9092";
            opt.Topic = "t6";
        });
        services.AddMessagingKafka(config);

        using var provider = services.BuildServiceProvider();
        provider.GetServices<IMessageSource>().Should().HaveCount(3);
        provider.GetServices<IMessagePublisher>().Should().HaveCount(3);
    }
}
