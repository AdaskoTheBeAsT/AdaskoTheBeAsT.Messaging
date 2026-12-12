@container
Feature: GoogleCloudPubSubMessaging
  Verify bidirectional Google Cloud Pub/Sub pull, ack deadline renewal, dead-lettering, and publishing against the emulator.

  Scenario: Pull, renew ack deadline, complete, dead-letter, and publish messages via Google Cloud Pub/Sub
    Given a running Google Cloud PubSub emulator with inbound, outbound, and dead-letter topics seeded with valid and poison messages
    When I pull both PubSub messages, renew ack deadline and complete the valid message, dead-letter the poison message, and publish an outbound message
    Then the valid PubSub message carries trace context and both outbound and DLQ subscriptions receive expected messages
