@container
Feature: RabbitMqMessaging
  Verify bidirectional RabbitMQ AMQP consume, ack, dead-letter exchange routing, and publishing against Testcontainers RabbitMQ.

  Scenario: Consume, ack, dead-letter, and publish messages via RabbitMQ
    Given a running RabbitMQ container with inbound, DLX, and outbound queues seeded with valid and poison messages
    When I consume both RabbitMQ messages, ack the valid message, dead-letter the poison message, and publish an outbound message
    Then the valid RabbitMQ message carries trace context and both outbound and DLQ queues contain expected messages
