# Gateway Refactor & Ingestion/Telemetry Review

## Scope

Reviewed the uploaded `gateway` project with emphasis on:

- HTTP ingestion and wallet/idempotency behavior
- Kafka producer/consumer configuration
- Redis hot-path operations
- SMPP dispatch and DLR correlation
- ClickHouse telemetry ingestion
- retry/DLQ behavior
- email dispatch resilience
- reconciliation and integration tests
- Gradle/runtime/test dependencies

## Important baseline problems found

### 1. Compile blockers

The original source contains malformed generic declarations:

- `ResponseEntity>` in `IngestionController`
- `List>` in `DlrWebhookDispatcher`

The original build also did not declare the Testcontainers dependencies required by `GatewayEndToEndIntegrationTest`.

### 2. Wallet/accounting consistency

The original ingestion path deducted the Redis wallet before Kafka publication but did not atomically record the ledger mutation.

Consequences:

- Kafka publication failure could leave the tenant charged.
- A process crash between Redis deduction and ledger recording could create reconciliation drift.
- The integration test manually recorded a ledger mutation after ingestion, masking the production accounting gap.

The refactor moves the wallet mutation and ledger stream append into the same Redis Lua operation. Kafka failure compensation also performs an atomic wallet refund + ledger event.

### 3. Kafka durability

The original producer used `acks=1`.

The refactor uses:

- `acks=all`
- producer idempotence
- bounded in-flight requests
- explicit delivery timeout
- JSON type headers/trusted packages

This reduces the probability of acknowledging a message before the broker has durably replicated it.

### 4. Telemetry loss on ClickHouse outage

The original `ClickHouseBatchSink` drained telemetry from memory and discarded the batch if ClickHouse insertion failed.

The refactor requeues the batch after an insertion failure and flushes remaining telemetry during shutdown.

This changes telemetry behavior from effectively at-most-once to at-least-once at the application buffer boundary.

### 5. DLR telemetry was incomplete/incorrect

The original DLR handler:

- hard-coded `TRANSACTIONAL`
- hard-coded error code `000`
- defaulted a missing DLR status to `DELIVERED`
- used raw generic types
- assumed required Redis metadata was always present

The refactor stores `trafficType` in the DLR correlation metadata, extracts `err:...`, uses `UNKNOWN` when the carrier does not provide a status, validates UUID metadata, and uses typed collections.

### 6. 9mobile transactional routing was incomplete

The project defined a `sms.tx.9mobile` topic and an SMPP bind, but transactional ingestion defaulted unknown carriers to MTN and the SMPP listener did not consume the 9mobile topic.

The refactor adds 9mobile topic routing/listening and expands the local Nigerian prefix fallback table.

MNP data remains authoritative when present in Redis.

### 7. SMPP telemetry metrics were not connected

`SmppMetricsRecorder` existed but the SMPP session did not use it.

The refactor connects:

- bind-up gauges
- in-flight window utilization
- submit response counters
- submit latency timers

### 8. Retry publication could lose a retry

The original retry scheduler removed a due item from the Redis ZSET before Kafka publication and did not restore it when Kafka publication failed.

The refactor reschedules the claimed item after a failed Kafka publication.

### 9. Redis stream consumer-group initialization

The original code attempted to create a consumer group on a potentially non-existent stream and silently ignored the exception.

The refactor creates a bootstrap stream entry when necessary and then creates the group from the latest offset.

### 10. Redis stream audit logic

The original wallet audit used stream size as a proxy for unprocessed records. Stream size is total retained records, not consumer-group pending records.

The refactor checks the consumer group's pending-message summary instead.

### 11. Redis TPS limiting

The original limiter used a per-second key with a two-second TTL. A burst at a second boundary could therefore exceed the intended one-second rate.

The refactor uses a Redis sorted-set rolling one-second window.

### 12. Email circuit breaker was ineffective

`@CircuitBreaker` was placed on a method called from the same bean. Spring AOP proxy interception is therefore bypassed by self-invocation.

The refactor moves the circuit-breaker-protected operation into `EmailDispatchService`, so calls cross the Spring proxy.

### 13. Dependency cleanup

Removed dependencies that were not used by the source:

- JPA starter
- Quartz starter
- duplicate WebMVC starter
- explicit Spring Kafka dependency
- Spring Cloud circuit-breaker dependency/BOM

Added/retained the dependencies actually required by the current source and tests:

- JDBC
- Actuator
- AOP
- Resilience4j Spring Boot 4
- Spring Kafka test support
- Testcontainers core/JUnit/Kafka/PostgreSQL/ClickHouse modules

### 14. Integration test correctness

The original integration test had several environment problems:

- Testcontainers dependencies were absent.
- Old Testcontainers package imports were used.
- A single Kafka container was asked to create topics with replication factor 3.
- The mock SMPP port was initialized in `@BeforeAll`, which can be too late for Spring's dynamic property resolution.

The refactor:

- uses Testcontainers 2.x modules/packages
- makes Kafka topic replication configurable and sets it to 1 in the integration test
- initializes the mock SMPP server before Spring context property resolution
- seeds the wallet through the same atomic wallet/ledger path used by production
- removes the manual production-like ledger mutation from the test

## Remaining architectural risks requiring a second-stage redesign

These are not hidden by the refactor and should be addressed before production scale-out.

### A. SMPP bind duplication across Kubernetes replicas — HIGH

The worker Deployment is horizontally scalable, but every worker pod currently creates every configured SMPP bind.

For example, 4 worker pods can attempt to establish 4 connections using the same MTN `systemId`/credentials. Increasing KEDA replicas can multiply this further.

Recommended architecture:

1. Separate the Kafka consumer workers from the SMPP connection workers.
2. Run SMPP bind managers as a controlled StatefulSet or explicitly shard bind ownership.
3. Assign one unique bind identity/credential to one active owner.
4. Use Kafka consumer groups only for message distribution, not as the mechanism for SMPP bind ownership.

### B. HTTP ingestion still has an acceptance/transaction boundary

The current API returns HTTP 202 before Kafka confirms publication.

The refactor compensates a failed Kafka send, but the strongest production design is:

`HTTP -> durable outbox -> database/stream transaction -> Kafka publisher -> consumer`

or an equivalent transactional messaging pattern.

This removes the remaining failure window between accepting the HTTP request and durable event publication.

### C. ClickHouse telemetry is at-least-once

Requeueing failed ClickHouse batches prevents data loss, but a failure after ClickHouse has accepted some rows can produce duplicates.

For strict telemetry correctness, introduce an event identifier/deduplication strategy or use a ClickHouse table design that tolerates repeated event delivery.

### D. SMPP text encoding/segmentation remains a protocol concern

The current codec declares GSM 7-bit data coding but encodes the message bytes as UTF-8. This is unsafe for non-ASCII SMS.

A production implementation should explicitly support:

- GSM 03.38/GSM-7
- UCS-2
- multipart SMS/UHD
- segment accounting
- correct `esm_class`, UDH and `data_coding`

The refactor intentionally does not rewrite this protocol layer because it is a separate carrier-interoperability change.

### E. DLR webhook delivery is still asynchronous fire-and-forget

The webhook is executed on a virtual thread, but a failed webhook is only logged.

For reliable customer callbacks, use a durable webhook/outbox topic with:

- retry/backoff
- timeout
- circuit breaker
- idempotency key
- dead-letter handling

## Validation performed

- Inspected all Java source files, tests, Gradle configuration and Kubernetes YAML in the uploaded archive.
- YAML files were parsed successfully.
- Java brace balance and malformed generic declarations were checked.
- A local `javac` syntax pass was attempted.
- Full Gradle execution could not be completed because the supplied Gradle wrapper attempted to download Gradle from `services.gradle.org`, while this execution environment has no external network access.

Therefore, the refactored project is **not claimed as fully build-verified** in this environment. The first CI/local command after restoring dependency access should be:

```bash
./gradlew clean test
```

For the integration test, Docker must be available because it uses Testcontainers.
