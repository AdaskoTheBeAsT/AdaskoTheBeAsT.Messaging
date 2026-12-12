@container
Feature: AwsSqsMessaging
  Verify bidirectional AWS SQS receive, visibility renewal, dead-lettering, and publishing against LocalStack.

  Scenario: Receive, renew lock, complete, dead-letter, and publish messages via AWS SQS
    Given a running LocalStack container with SQS inbound, dead-letter, and outbound queues seeded with valid and poison messages
    When I consume SQS messages, renew visibility lock, dead-letter poison payloads, and publish an outbound message to SQS
    Then the valid SQS message carries trace context, the DLQ receives the poison body, and the outbound queue delivers the published message
