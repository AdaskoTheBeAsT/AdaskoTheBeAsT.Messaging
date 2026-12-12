@container
Feature: AzureServiceBusMessaging
  Verify bidirectional Azure Service Bus message receive, complete, dead-letter, and publish against the emulator.

  Scenario: Receive, complete, dead-letter, and publish messages via Azure Service Bus
    Given a running Azure Service Bus emulator seeded with valid and poison messages
    When I receive both Service Bus messages, complete the valid message, dead-letter the poison message, and publish an outbound message
    Then the valid Service Bus message carries trace context and the outbound queue receives the published message
