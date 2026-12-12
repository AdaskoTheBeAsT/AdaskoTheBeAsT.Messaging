@container
Feature: AzureEventHubsMessaging
  Verify bidirectional Azure Event Hubs consume, checkpoint, dead-letter, and publish against the Event Hubs emulator.

  Scenario: Consume, checkpoint, dead-letter, and publish events via Azure Event Hubs
    Given a running Azure Event Hubs emulator backed by Azurite checkpoint storage seeded with valid and poison events
    When I consume both Event Hubs events, checkpoint the valid event, dead-letter the poison event, and publish an outbound event
    Then the valid Event Hubs event carries trace context and both outbound and DLQ hubs contain expected events
