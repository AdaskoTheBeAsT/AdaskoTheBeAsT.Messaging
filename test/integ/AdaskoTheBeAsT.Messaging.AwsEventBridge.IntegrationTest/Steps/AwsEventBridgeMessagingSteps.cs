using System;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using AdaskoTheBeAsT.Messaging.IntegrationTest.Shared;
using Amazon.EventBridge;
using Amazon.EventBridge.Model;
using Amazon.Runtime;
using Amazon.SQS;
using Amazon.SQS.Model;
using AwesomeAssertions;
using Reqnroll;
using Testcontainers.LocalStack;
using Xunit;

#pragma warning disable IDISP003, IDISP006, IDISP013 // Reqnroll scenario manages Testcontainers and AWS clients in IAsyncDisposable.

namespace AdaskoTheBeAsT.Messaging.AwsEventBridge.IntegrationTest.Steps;

[Binding]
[Scope(Feature = "AwsEventBridgeMessaging")]
public sealed class AwsEventBridgeMessagingSteps : IAsyncDisposable
{
    private const string Region = "us-east-1";
    private const string AccessKey = "test";
    private const string SecretKey = "test";

    private LocalStackContainer? _container;
    private AmazonSQSClient? _sqsClient;
    private AmazonEventBridgeClient? _ebClient;
    private string _serviceUrl = string.Empty;
    private string _targetQueueUrl = string.Empty;

    private string? _eventSource;
    private string? _detailType;
    private ContainerTestGuard.IntegrationPayload? _deliveredPayload;

    [Given("a running LocalStack container with an EventBridge rule routing messaging events to an SQS target queue")]
    public async Task GivenRunningLocalStackEventBridgeAsync()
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
        _ebClient = new AmazonEventBridgeClient(
            credentials,
            new AmazonEventBridgeConfig
            {
                ServiceURL = _serviceUrl,
                AuthenticationRegion = Region,
            });

        _targetQueueUrl = (await _sqsClient.CreateQueueAsync("messaging-eb-target", ct)).QueueUrl;
        var targetQueueArn = (await _sqsClient.GetQueueAttributesAsync(_targetQueueUrl, ["QueueArn"], ct)).QueueARN;

        await _ebClient.PutRuleAsync(
            new PutRuleRequest
            {
                Name = "messaging-events-rule",
                EventBusName = "default",
                EventPattern = """{"source":["adaskothebeast.messaging"]}""",
                State = RuleState.ENABLED,
            },
            ct);
        await _ebClient.PutTargetsAsync(
            new PutTargetsRequest
            {
                Rule = "messaging-events-rule",
                EventBusName = "default",
                Targets =
                [
                    new Target
                    {
                        Id = "sqs-target",
                        Arn = targetQueueArn,
                    },
                ],
            },
            ct);
    }

    [When("I publish an event via AwsEventBridgeMessagePublisher")]
    public async Task WhenIPublishViaEventBridgeAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        var outbound = ContainerTestGuard.CreateOutboundMessage(
            new ContainerTestGuard.IntegrationPayload("eb-1", "corr-eb-1", "event", 10),
            subject: "OrderDispatched",
            traceParent: "00-aws-eb-trace-01",
            traceState: "st=eb");

        using (var ebPublisher = new AwsEventBridgeMessagePublisher(
                   new AwsEventBridgePublisherOptions
                   {
                       PublisherName = "aws-eb-out",
                       EventBusName = "default",
                       Source = "adaskothebeast.messaging",
                       DetailType = "DefaultEvent",
                       Region = Region,
                       ServiceUrl = _serviceUrl,
                       AccessKeyId = AccessKey,
                       SecretAccessKey = SecretKey,
                   }))
        {
            await ebPublisher.PublishAsync(outbound, ct);
        }

        var ebMsg = await ReceiveSingleMessageAsync(_sqsClient!, _targetQueueUrl, ct);
        ebMsg.Should().NotBeNull();

        using var doc = JsonDocument.Parse(ebMsg.Body);
        _eventSource = doc.RootElement.GetProperty("source").GetString();
        _detailType = doc.RootElement.GetProperty("detail-type").GetString();
        var detailJson = doc.RootElement.GetProperty("detail").GetRawText();
        _deliveredPayload = ContainerTestGuard.DeserializePayload(detailJson);
    }

    [Then("the SQS target receives the EventBridge envelope with the expected source, detail-type, and payload detail")]
    public void ThenEventBridgeResultsMatchExpectations()
    {
        _eventSource.Should().Be("adaskothebeast.messaging");
        _detailType.Should().Be("OrderDispatched");
        _deliveredPayload.Should().NotBeNull();
        _deliveredPayload.Id.Should().Be("eb-1");
        _deliveredPayload.CorrelationId.Should().Be("corr-eb-1");
    }

    public async ValueTask DisposeAsync()
    {
        _ebClient?.Dispose();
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
