@container
Feature: RabbitMqStreamsMessaging
  Verify bidirectional RabbitMQ Streams consume, offset store, dead-lettering, and publishing against RabbitMQ Streams.

  Scenario: Consume, complete, dead-letter, and publish messages via RabbitMQ Streams
    Given a running RabbitMQ Streams container with inbound, outbound, and dead-letter streams seeded with valid and poison messages
    When I consume both stream messages, complete the valid message, dead-letter the poison message, and publish an outbound stream message
    Then the valid stream message carries trace context and both outbound and DLQ streams contain expected messages
