using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using AdaskoTheBeAsT.Messaging.IntegrationTest.Shared;
using Amazon.Runtime;
using Amazon.SQS;
using Amazon.SQS.Model;
using AwesomeAssertions;
using Reqnroll;
using Testcontainers.LocalStack;
using Xunit;

#pragma warning disable IDISP003, IDISP006, IDISP013 // Reqnroll scenario manages Testcontainers and SQS client lifecycle in IAsyncDisposable.

namespace AdaskoTheBeAsT.Messaging.AwsSqs.IntegrationTest.Steps;

[Binding]
[Scope(Feature = "AwsSqsMessaging")]
public sealed class AwsSqsMessagingSteps : IAsyncDisposable
{
    private const string Region = "us-east-1";
    private const string AccessKey = "test";
    private const string SecretKey = "test";

    private LocalStackContainer? _container;
    private AmazonSQSClient? _sqsClient;
    private string _serviceUrl = string.Empty;
    private string _inboundQueue = string.Empty;
    private string _dlqQueue = string.Empty;
    private string _outboundQueue = string.Empty;

    private ContainerTestGuard.IntegrationPayload? _receivedPayload;
    private string? _receivedTraceParent;
    private string? _dlqBody;
    private ContainerTestGuard.IntegrationPayload? _publishedPayload;
    private string? _publishedTraceParent;

    [Given(
        "a running LocalStack container with SQS inbound, dead-letter, and outbound queues seeded with valid and poison messages")]
    public async Task GivenRunningLocalStackSqsAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        _container = new LocalStackBuilder("localstack/localstack:4.2.0").Build();
        await _container.StartAsync(ct);

        _serviceUrl = _container.GetConnectionString();
        var credentials = new BasicAWSCredentials(AccessKey, SecretKey);

        _sqsClient = new AmazonSQSClient(
            credentials,
            new AmazonSQSConfig
            {
                ServiceURL = _serviceUrl,
                AuthenticationRegion = Region,
            });

        _inboundQueue = (await _sqsClient.CreateQueueAsync("messaging-sqs-in", ct)).QueueUrl;
        _dlqQueue = (await _sqsClient.CreateQueueAsync("messaging-sqs-dlq", ct)).QueueUrl;
        _outboundQueue = (await _sqsClient.CreateQueueAsync("messaging-sqs-out", ct)).QueueUrl;

        var inbound = ContainerTestGuard.CreateOutboundMessage(
            new ContainerTestGuard.IntegrationPayload("sqs-1", "corr-sqs-1", "inbound", 1),
            traceParent: "00-aws-sqs-trace-01");

        await _sqsClient.SendMessageAsync(
            new SendMessageRequest
            {
                QueueUrl = _inboundQueue,
                MessageBody = inbound.GetBodyAsUtf8String(),
                MessageAttributes = new Dictionary<string, MessageAttributeValue>(StringComparer.Ordinal)
                {
                    [MessagingHeaderNames.TraceParent] = new()
                    {
                        DataType = "String",
                        StringValue = "00-aws-sqs-trace-01",
                    },
                },
            },
            ct);
        await _sqsClient.SendMessageAsync(_inboundQueue, "invalid-sqs-json", ct);
    }

    [When(
        "I consume SQS messages, renew visibility lock, dead-letter poison payloads, and publish an outbound message to SQS")]
    public async Task WhenIExerciseAwsSqsAsync()
    {
        var ct = TestContext.Current.CancellationToken;

        using (var source = new AwsSqsMessageSource(
                   new AwsSqsSourceOptions
                   {
                       SourceName = "aws-sqs-in",
                       QueueUrl = _inboundQueue,
                       DeadLetterQueueUrl = _dlqQueue,
                       Region = Region,
                       ServiceUrl = _serviceUrl,
                       AccessKeyId = AccessKey,
                       SecretAccessKey = SecretKey,
                   }))
        {
            var leases = new List<IMessageLease>();
            var deadline = DateTimeOffset.UtcNow.AddSeconds(20);
            while (leases.Count < 2
                   && DateTimeOffset.UtcNow < deadline)
            {
                var batch = await source.ReceiveAsync(2 - leases.Count, TimeSpan.FromSeconds(2), ct);
                leases.AddRange(batch);
            }

            leases.Should().HaveCount(2);
            IMessageLease? validLease = null;
            IMessageLease? poisonLease = null;
            foreach (var lease in leases)
            {
                if (lease.TryDeserializeJson(
                        ContainerTestGuard.IntegrationPayloadJsonContext.Default.IntegrationPayload,
                        out var parsed,
                        out _))
                {
                    validLease = lease;
                    _receivedPayload = parsed;
                }
                else
                {
                    poisonLease = lease;
                }
            }

            validLease.Should().NotBeNull();
            _receivedTraceParent = validLease.TraceParent;
            await validLease.RenewLockAsync(ct);
            await validLease.CompleteAsync(ct);

            poisonLease.Should().NotBeNull();
            await poisonLease.DeadLetterAsync("InvalidPayload", "Bad JSON", ct);
        }

        var dlqMsg = await ReceiveSingleMessageAsync(_sqsClient!, _dlqQueue, ct);
        dlqMsg.Should().NotBeNull();
        _dlqBody = dlqMsg.Body;

        var outbound = ContainerTestGuard.CreateOutboundMessage(
            new ContainerTestGuard.IntegrationPayload("sqs-1", "corr-sqs-1", "outbound", 2),
            subject: "job.completed",
            traceParent: "00-aws-sqs-trace-01",
            traceState: "st=sqs");

        using (var sqsPublisher = new AwsSqsMessagePublisher(
                   new AwsSqsPublisherOptions
                   {
                       PublisherName = "aws-sqs-out",
                       QueueUrl = _outboundQueue,
                       Region = Region,
                       ServiceUrl = _serviceUrl,
                       AccessKeyId = AccessKey,
                       SecretAccessKey = SecretKey,
                   }))
        {
            await sqsPublisher.PublishAsync(outbound, ct);
        }

        var outMsg = await ReceiveSingleMessageAsync(_sqsClient!, _outboundQueue, ct);
        outMsg.Should().NotBeNull();
        _publishedPayload = ContainerTestGuard.DeserializePayload(outMsg.Body);
        if (outMsg.MessageAttributes is not null
            && outMsg.MessageAttributes.TryGetValue(MessagingHeaderNames.TraceParent, out var tp))
        {
            _publishedTraceParent = tp.StringValue;
        }
    }

    [Then(
        "the valid SQS message carries trace context, the DLQ receives the poison body, and the outbound queue delivers the published message")]
    public void ThenAwsSqsResultsMatchExpectations()
    {
        _receivedPayload.Should().NotBeNull();
        _receivedPayload.Id.Should().Be("sqs-1");
        _receivedTraceParent.Should().Be("00-aws-sqs-trace-01");
        _dlqBody.Should().Be("invalid-sqs-json");

        _publishedPayload.Should().NotBeNull();
        _publishedPayload.Id.Should().Be("sqs-1");
        _publishedPayload.Kind.Should().Be("outbound");
        _publishedTraceParent.Should().Be("00-aws-sqs-trace-01");
    }

    public async ValueTask DisposeAsync()
    {
        _sqsClient?.Dispose();
        if (_container is not null)
        {
            await _container.DisposeAsync();
        }
    }

    private static async Task<Message?> ReceiveSingleMessageAsync(
        AmazonSQSClient sqsClient,
        string queueUrl,
        CancellationToken ct)
    {
        var deadline = DateTimeOffset.UtcNow.AddSeconds(20);
        while (DateTimeOffset.UtcNow < deadline)
        {
            var resp = await sqsClient.ReceiveMessageAsync(
                new ReceiveMessageRequest
                {
                    QueueUrl = queueUrl,
                    MaxNumberOfMessages = 1,
                    WaitTimeSeconds = 2,
                    MessageAttributeNames = ["All"],
                },
                ct);
            if (resp.Messages is { Count: > 0 })
            {
                return resp.Messages[0];
            }
        }

        return null;
    }
}
