@container
Feature: AwsEventBridgeMessaging
  Verify AWS EventBridge publishing routes events with source, detail-type, and JSON detail to an SQS target in LocalStack.

  Scenario: Publish an event via AwsEventBridgeMessagePublisher and verify SQS delivery
    Given a running LocalStack container with an EventBridge rule routing messaging events to an SQS target queue
    When I publish an event via AwsEventBridgeMessagePublisher
    Then the SQS target receives the EventBridge envelope with the expected source, detail-type, and payload detail
