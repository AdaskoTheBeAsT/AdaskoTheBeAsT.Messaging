using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.Abstractions;
using AdaskoTheBeAsT.Messaging.AwsSqs;
using AdaskoTheBeAsT.Messaging.IntegrationTest.Shared;
using Amazon.Runtime;
using Amazon.SimpleNotificationService;
using Amazon.SimpleNotificationService.Model;
using Amazon.SQS;
using AwesomeAssertions;
using Reqnroll;
using Testcontainers.LocalStack;
using Xunit;

#pragma warning disable IDISP003, IDISP006, IDISP013 // Reqnroll scenario manages Testcontainers and AWS clients in IAsyncDisposable.

namespace AdaskoTheBeAsT.Messaging.AwsSns.IntegrationTest.Steps;

[Binding]
[Scope(Feature = "AwsSnsMessaging")]
public sealed class AwsSnsMessagingSteps : IAsyncDisposable
{
    private const string Region = "us-east-1";
    private const string AccessKey = "test";
    private const string SecretKey = "test";

    private LocalStackContainer? _container;
    private AmazonSQSClient? _sqsClient;
    private AmazonSimpleNotificationServiceClient? _snsClient;
    private string _serviceUrl = string.Empty;
    private string _subscriberQueueUrl = string.Empty;
    private string _topicArn = string.Empty;

    private ContainerTestGuard.IntegrationPayload? _deliveredPayload;
    private string? _deliveredSubject;
    private string? _deliveredTraceParent;

    [Given("a running LocalStack container with an SNS topic subscribed to an SQS verification queue")]
    public async Task GivenRunningLocalStackSnsAsync()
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
        _snsClient = new AmazonSimpleNotificationServiceClient(
            credentials,
            new AmazonSimpleNotificationServiceConfig
            {
                ServiceURL = _serviceUrl,
                AuthenticationRegion = Region,
            });

        _subscriberQueueUrl = (await _sqsClient.CreateQueueAsync("messaging-sns-subscriber", ct)).QueueUrl;
        var subscriberQueueArn =
            (await _sqsClient.GetQueueAttributesAsync(_subscriberQueueUrl, ["QueueArn"], ct)).QueueARN;

        _topicArn = (await _snsClient.CreateTopicAsync("messaging-sns-events", ct)).TopicArn;
        await _snsClient.SubscribeAsync(
            new SubscribeRequest
            {
                TopicArn = _topicArn,
                Protocol = "sqs",
                Endpoint = subscriberQueueArn,
            },
            ct);
    }

    [When(
        "I publish a message with W3C trace context via AwsSnsMessagePublisher and consume it via AwsSqsMessageSource with UnwrapSnsEnvelope enabled")]
    public async Task WhenIPublishViaSnsAndConsumeUnwrappedAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var outbound = ContainerTestGuard.CreateOutboundMessage(
            new ContainerTestGuard.IntegrationPayload("sns-1", "corr-sns-1", "notification", 9),
            subject: "alert.raised",
            traceParent: "00-aws-sns-trace-01",
            traceState: "st=sns");

        using (var snsPublisher = new AwsSnsMessagePublisher(
                   new AwsSnsPublisherOptions
                   {
                       PublisherName = "aws-sns-out",
                       TopicArn = _topicArn,
                       Region = Region,
                       ServiceUrl = _serviceUrl,
                       AccessKeyId = AccessKey,
                       SecretAccessKey = SecretKey,
                   }))
        {
            await snsPublisher.PublishAsync(outbound, ct);
        }

        using var sqsSource = new AwsSqsMessageSource(
            new AwsSqsSourceOptions
            {
                SourceName = "aws-sqs-unwrapped",
                QueueUrl = _subscriberQueueUrl,
                Region = Region,
                ServiceUrl = _serviceUrl,
                AccessKeyId = AccessKey,
                SecretAccessKey = SecretKey,
                UnwrapSnsEnvelope = true,
            });

        var leases = new List<IMessageLease>();
        var deadline = DateTimeOffset.UtcNow.AddSeconds(20);
        while (leases.Count == 0
               && DateTimeOffset.UtcNow < deadline)
        {
            var batch = await sqsSource.ReceiveAsync(1, TimeSpan.FromSeconds(2), ct);
            leases.AddRange(batch);
        }

        leases.Should().ContainSingle();
        var lease = leases[0];
        _deliveredPayload = ContainerTestGuard.DeserializePayload(lease.Body.Span);
        _deliveredSubject = lease.Subject;
        _deliveredTraceParent = lease.TraceParent;
        await lease.CompleteAsync(ct);
    }

    [Then("the subscribed SQS queue receives the unwrapped message payload, subject, and trace attribute")]
    public void ThenSnsResultsMatchExpectations()
    {
        _deliveredPayload.Should().NotBeNull();
        _deliveredPayload.Id.Should().Be("sns-1");
        _deliveredPayload.CorrelationId.Should().Be("corr-sns-1");
        _deliveredSubject.Should().Be("alert.raised");
        _deliveredTraceParent.Should().Be("00-aws-sns-trace-01");
    }

    public async ValueTask DisposeAsync()
    {
        _snsClient?.Dispose();
        _sqsClient?.Dispose();
        if (_container is not null)
        {
            await _container.DisposeAsync();
        }
    }
}
