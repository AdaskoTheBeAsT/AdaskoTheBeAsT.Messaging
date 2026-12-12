@container
Feature: KafkaMessaging
  Verify bidirectional Apache Kafka consume, commit, dead-lettering, and publishing against Testcontainers Kafka.

  Scenario: Consume, commit, dead-letter, and publish messages via Kafka
    Given a running Kafka container with inbound, outbound, and dead-letter topics seeded with valid and poison messages
    When I consume both Kafka messages, complete the valid message, dead-letter the poison message, and publish an outbound message
    Then the valid Kafka message carries trace context and both outbound and DLQ topics contain expected messages
