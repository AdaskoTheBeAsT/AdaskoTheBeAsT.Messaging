# AdaskoTheBeAsT.Messaging

Payload-agnostic, bidirectional messaging abstractions and modular broker packages for .NET (`net10.0`, `net11.0`), designed for cloud-native workers, event-driven pipelines, and NativeAOT compatibility.

## Packages

| Package | Description |
| --- | --- |
| `AdaskoTheBeAsT.Messaging.Abstractions` | Core `IMessageSource`, `IMessageLease`, `IMessagePublisher`, `OutboundMessage`, resolvers, AOT-safe `JsonMessageSerializer`, and W3C trace header constants. Zero broker SDK dependencies. |
| `AdaskoTheBeAsT.Messaging.AzureServiceBus` | Azure Service Bus queue/subscription source (PeekLock, lock renewal, DLQ) and queue/topic publisher. |
| `AdaskoTheBeAsT.Messaging.AzureStorageQueue` | Azure Storage Queue source (visibility renewal, optional Base64 decoding, DLQ forwarding) and publisher. |
| `AdaskoTheBeAsT.Messaging.AzureEventHubs` | Azure Event Hubs `EventProcessorClient` source (Azure Blob checkpointing + DLQ hub) and `EventHubProducerClient` publisher. |
| `AdaskoTheBeAsT.Messaging.AwsSqs` | Amazon SQS source (visibility renewal, DLQ forwarding, optional SNS envelope unwrapping) and standard/FIFO publisher. |
| `AdaskoTheBeAsT.Messaging.AwsSns` | Amazon SNS topic publisher (standard & FIFO) with W3C trace attributes. |
| `AdaskoTheBeAsT.Messaging.AwsEventBridge` | Amazon EventBridge publisher (`EventBusName`, `Source`, `DetailType`, `TraceHeader`). |
| `AdaskoTheBeAsT.Messaging.GoogleCloudPubSub` | Google Cloud Pub/Sub pull source (ack-deadline renewal, DLQ topic) and topic publisher (ordering key). |
| `AdaskoTheBeAsT.Messaging.Kafka` | Apache Kafka manual-offset consumer source (seek on abandon, DLQ topic) and idempotent producer publisher. |
| `AdaskoTheBeAsT.Messaging.RabbitMq` | RabbitMQ AMQP 0-9-1 consumer source (ack/nack/DLX) and confirmed publisher. |
| `AdaskoTheBeAsT.Messaging.RabbitMq.Streams` | RabbitMQ Streams binary protocol consumer source (offset storage, DLQ stream) and confirmed publisher. |
| `AdaskoTheBeAsT.Messaging.Webhook` | SSRF-hardened outbound HTTP webhook publisher with HMAC-SHA256 signing, Microsoft Entra ID M2M bearer tokens, and `Microsoft.Extensions.Http.Resilience`. |

## Quick Start

```csharp
using AdaskoTheBeAsT.Messaging.Abstractions;
using AdaskoTheBeAsT.Messaging.RabbitMq;
using Microsoft.Extensions.DependencyInjection;

var services = new ServiceCollection();
services.AddMessagingAbstractions();
services.AddRabbitMqMessageSource(o =>
{
    o.SourceName = "orders-in";
    o.ConnectionString = "amqp://guest:guest@localhost:5672/";
    o.QueueName = "orders";
});
services.AddRabbitMqMessagePublisher(o =>
{
    o.PublisherName = "events-out";
    o.ConnectionString = "amqp://guest:guest@localhost:5672/";
    o.Exchange = "events";
    o.RoutingKey = "orders.completed";
});
```

## Integration Tests (Reqnroll + Testcontainers)

Every transport package has a dedicated Reqnroll BDD integration test suite under `test/integ/`.

- **Webhook (live Kestrel):** runs automatically with `dotnet test`.
- **10 Broker Emulators (Testcontainers):** opt-in via `MESSAGING_RUN_CONTAINER_TESTS=true`:

```powershell
$env:MESSAGING_RUN_CONTAINER_TESTS = "true"
dotnet test AdaskoTheBeAsT.Messaging.slnx --configuration Release
```

## License

MIT License. See [LICENSE](LICENSE).
