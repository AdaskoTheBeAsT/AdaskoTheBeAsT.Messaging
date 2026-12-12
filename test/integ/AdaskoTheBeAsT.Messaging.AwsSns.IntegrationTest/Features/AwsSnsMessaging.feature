@container
Feature: AwsSnsMessaging
  Verify AWS SNS publishing with W3C trace context and SNS-to-SQS envelope unwrapping against LocalStack.

  Scenario: Publish via AWS SNS and unwrap the SNS envelope from a subscribed SQS queue
    Given a running LocalStack container with an SNS topic subscribed to an SQS verification queue
    When I publish a message with W3C trace context via AwsSnsMessagePublisher and consume it via AwsSqsMessageSource with UnwrapSnsEnvelope enabled
    Then the subscribed SQS queue receives the unwrapped message payload, subject, and trace attribute
