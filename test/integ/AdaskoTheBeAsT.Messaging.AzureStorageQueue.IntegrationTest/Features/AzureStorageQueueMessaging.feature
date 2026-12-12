@container
Feature: AzureStorageQueueMessaging
  Verify bidirectional Azure Storage Queue receive, lock renewal, dead-lettering, and publishing against Azurite.

  Scenario: Receive, renew, complete, dead-letter, and publish messages via Azure Storage Queue
    Given a running Azurite Storage Queue container seeded with valid and poison messages
    When I receive both Storage Queue messages, renew lock and complete the valid message, dead-letter the poison message, and publish an outbound message
    Then the valid Storage Queue message matches, the DLQ queue holds the poison message, and the outbound queue holds the published message
