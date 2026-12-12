Feature: WebhookMessageDelivery
  Verify real HTTP webhook delivery with HMAC-SHA256 signing, resilience retries, SSRF blocking, and fail-fast 4xx behavior against Kestrel.

  Scenario: Deliver signed webhook message after transient 503 recovery
    Given a real Kestrel webhook receiver that returns 503 on the first attempt and 202 thereafter
    When I publish a JSON message through AddWebhookMessagePublisher with HMAC-SHA256 signing
    Then Kestrel receives the retried POST with valid HMAC-SHA256 signature, trace headers, and matching JSON payload

  Scenario: Block loopback webhook target when SSRF protection is enabled
    Given a real Kestrel webhook receiver on loopback
    When I publish a webhook message with AllowPrivateNetworkTargets set to false
    Then the request is rejected before reaching Kestrel

  Scenario: Fail fast without retry on 400 Bad Request
    Given a real Kestrel webhook receiver that always returns 400 Bad Request
    When I publish a signed webhook message and capture any failure
    Then the delivery fails with InvalidOperationException after exactly one attempt
