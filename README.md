# Gateway — High-Throughput SMS Messaging Gateway

A Spring Boot 4.2-based messaging gateway for high-throughput SMS ingestion, carrier routing, SMPP delivery, delivery-receipt processing, wallet charging, retry/DLQ processing, email notifications, and telemetry collection.

The gateway is designed around:

- Spring Boot 4.2
- Java 21
- Apache Kafka
- Redis
- PostgreSQL
- ClickHouse
- SMPP
- Kubernetes
- KEDA
- Prometheus
- Resilience4j
- Testcontainers

The application provides a low-latency HTTP ingestion path while using Kafka to decouple ingestion from carrier delivery and downstream processing.

---

## Table of Contents

1. [Overview](#overview)
2. [Architecture](#architecture)
3. [Core Components](#core-components)
4. [Message Flow](#message-flow)
5. [Ingestion Flow](#ingestion-flow)
6. [Wallet and Idempotency](#wallet-and-idempotency)
7. [Kafka Architecture](#kafka-architecture)
8. [Carrier Routing](#carrier-routing)
9. [SMPP Processing](#smpp-processing)
10. [DLR Processing](#dlr-processing)
11. [Telemetry](#telemetry)
12. [ClickHouse](#clickhouse)
13. [Retry and DLQ](#retry-and-dlq)
14. [Email Processing](#email-processing)
15. [Redis TPS Limiting](#redis-tps-limiting)
16. [Wallet Reconciliation](#wallet-reconciliation)
17. [Observability](#observability)
18. [Project Structure](#project-structure)
19. [Technology Stack](#technology-stack)
20. [Prerequisites](#prerequisites)
21. [Configuration](#configuration)
22. [Environment Variables](#environment-variables)
23. [Local Development](#local-development)
24. [Running with Gradle](#running-with-gradle)
25. [Running Tests](#running-tests)
26. [Integration Testing](#integration-testing)
27. [Docker Compose](#docker-compose)
28. [Kubernetes Deployment](#kubernetes-deployment)
29. [KEDA Autoscaling](#keda-autoscaling)
30. [Prometheus Alerts](#prometheus-alerts)
31. [Health Checks](#health-checks)
32. [API](#api)
33. [Operational Considerations](#operational-considerations)
34. [Production Architecture Risks](#production-architecture-risks)
35. [Security Considerations](#security-considerations)
36. [Performance Considerations](#performance-considerations)
37. [Telemetry Delivery Guarantees](#telemetry-delivery-guarantees)
38. [Known Limitations](#known-limitations)
39. [Refactoring Summary](#refactoring-summary)
40. [Validation](#validation)
41. [Recommended Production Roadmap](#recommended-production-roadmap)
42. [Troubleshooting](#troubleshooting)
43. [License](#license)

---

# Overview

The Gateway receives SMS dispatch requests over HTTP, validates and charges the tenant, determines the appropriate carrier, publishes the message to Kafka, and asynchronously delivers the message through SMPP.

The gateway also receives carrier delivery receipts, correlates them with the original message, publishes telemetry, and optionally invokes customer webhooks.

The architecture is intended to keep the HTTP ingestion path lightweight while moving carrier delivery and telemetry operations to asynchronous workers.

At a high level:

```text
                         ┌──────────────────────┐
                         │      Client/API      │
                         └──────────┬───────────┘
                                    │
                                    ▼
                         ┌──────────────────────┐
                         │  IngestionController │
                         └──────────┬───────────┘
                                    │
                       ┌────────────┴────────────┐
                       │                         │
                       ▼                         ▼
                ┌──────────────┐          ┌──────────────┐
                │    Redis     │          │    Kafka     │
                │ Wallet /     │          │ Message      │
                │ Idempotency  │          │ Events       │
                └──────────────┘          └──────┬───────┘
                                                  │
                                                  ▼
                                       ┌──────────────────┐
                                       │ Carrier Consumer │
                                       └────────┬─────────┘
                                                │
                                                ▼
                                       ┌──────────────────┐
                                       │   SMPP Session   │
                                       └────────┬─────────┘
                                                │
                                                ▼
                                       ┌──────────────────┐
                                       │ Mobile Carrier   │
                                       └────────┬─────────┘
                                                │
                                                ▼
                                       ┌──────────────────┐
                                       │       DLR        │
                                       └────────┬─────────┘
                                                │
                           ┌────────────────────┼────────────────────┐
                           │                    │                    │
                           ▼                    ▼                    ▼
                     ┌──────────┐        ┌────────────┐       ┌──────────┐
                     │ Redis    │        │ ClickHouse │       │ Webhook  │
                     │ Correlation│      │ Telemetry  │       │ Customer │
                     └──────────┘        └────────────┘       └──────────┘
```

---

# Architecture

The Gateway is divided into several logical areas.

```text
com.gateway.gateway
│
├── billing
│   └── WalletReconciliationService
│
├── config
│   └── KafkaConfig
│
├── email
│   ├── EmailDispatchService
│   └── EmailDispatchWorker
│
├── ingestion
│   └── IngestionController
│
├── metrics
│   └── SmppMetricsRecorder
│
├── model
│   ├── DispatchRequest
│   ├── MessageEvent
│   └── TelemetryEvent
│
├── redis
│   └── HotPathRedisService
│
├── retry
│   └── RetryDlqProcessor
│
├── smpp
│   ├── SmppCarrierPoolManager
│   ├── SmppPduCodec
│   └── SmppTrxSession
│
└── telemetry
    ├── ClickHouseBatchSink
    └── DlrWebhookDispatcher
```

---

# Core Components

## IngestionController

Responsible for:

- accepting SMS requests
- validating requests
- resolving the carrier
- enforcing idempotency
- checking wallet balance
- deducting the required amount
- recording the wallet ledger event
- publishing the message to Kafka
- compensating the wallet when Kafka publication fails

The ingestion API is intentionally asynchronous.

A successful ingestion returns an acceptance response rather than waiting for carrier delivery.

---

## HotPathRedisService

Provides the Redis operations used by the latency-sensitive path.

Responsibilities include:

- tenant wallet balance
- wallet ledger
- idempotency keys
- message/DLR correlation metadata
- carrier prefix lookup
- rolling TPS limiting
- Redis Stream operations
- retry scheduling

Redis is treated as the high-speed state store for operations that must occur during ingestion or delivery.

---

## KafkaConfig

Configures the Kafka producer and consumer behavior.

Producer settings include:

- `acks=all`
- idempotent publishing
- bounded in-flight requests
- LZ4 compression
- batching
- delivery timeout
- JSON message serialization

Consumer settings include:

- manual offset handling
- bounded poll size
- JSON trusted packages
- earliest offset behavior

---

## SmppCarrierPoolManager

Maintains configured SMPP carrier sessions.

Configured carriers include:

- MTN
- GLO
- AIRTEL
- 9MOBILE

Each carrier can have its own:

- host
- port
- system ID
- password
- maximum TPS
- SMPP window size

---

## SmppTrxSession

Responsible for:

- SMPP bind
- submit_sm processing
- response handling
- sequence numbers
- message correlation
- DLR reception
- connection lifecycle
- SMPP metrics

---

## SmppPduCodec

Responsible for encoding/decoding SMPP PDUs.

This component is intentionally isolated because SMPP encoding is protocol-sensitive and may differ between carriers.

---

## SmppMetricsRecorder

Records operational SMPP metrics such as:

- bind status
- active sessions
- in-flight submissions
- submit responses
- submission latency
- carrier-specific performance

---

## ClickHouseBatchSink

Buffers telemetry events and writes them to ClickHouse in batches.

The refactored implementation:

- batches telemetry
- flushes periodically
- requeues failed batches
- attempts a final flush during shutdown

This prevents telemetry from being silently discarded during transient ClickHouse failures.

---

## DlrWebhookDispatcher

Processes DLR webhook notifications.

It:

- validates DLR metadata
- resolves the original message
- determines the traffic type
- extracts the carrier error code
- creates telemetry
- dispatches the customer webhook

---

## RetryDlqProcessor

Handles retryable messages and DLQ processing.

It manages:

- retry scheduling
- delayed retry publication
- retry attempts
- DLQ movement
- Kafka publication failure recovery

---

## WalletReconciliationService

Audits Redis wallet ledger activity and detects inconsistencies between wallet state and ledger events.

The refactored implementation does not treat Redis Stream length as the number of pending/unprocessed records.

It uses consumer-group pending information instead.

---

# Message Flow

A typical SMS transaction follows this sequence:

```text
1. Client submits SMS
        │
        ▼
2. IngestionController
        │
        ├── Validate request
        │
        ├── Check idempotency
        │
        ├── Resolve carrier
        │
        ├── Check TPS
        │
        └── Deduct wallet
        │
        ▼
3. Kafka publication
        │
        ▼
4. HTTP 202 Accepted
        │
        ▼
5. Carrier Kafka consumer
        │
        ▼
6. SMPP submit_sm
        │
        ▼
7. Carrier response
        │
        ▼
8. DLR
        │
        ├── Redis correlation
        ├── Telemetry
        ├── ClickHouse
        └── Customer webhook
```

---

# Ingestion Flow

The HTTP ingestion path is designed for low latency.

Conceptually:

```text
POST /api/v1/messages
        │
        ▼
Validate
        │
        ▼
Idempotency check
        │
        ▼
Resolve carrier
        │
        ▼
Rate/TPS check
        │
        ▼
Atomic wallet deduction
        │
        ▼
Kafka publish
        │
        ▼
202 Accepted
```

The gateway does not wait for:

- SMPP connection
- SMPP submit response
- mobile-network delivery
- DLR
- ClickHouse insertion

before returning the HTTP acceptance response.

---

# Wallet and Idempotency

Wallet operations are part of the ingestion hot path.

The refactor uses an atomic Redis operation for:

```text
Wallet deduction
+
Ledger append
+
Idempotency state
```

This reduces the possibility of:

```text
wallet deducted
       ↓
process crashes
       ↓
ledger not recorded
```

## Kafka Failure Compensation

If Kafka publication fails after wallet deduction, the gateway performs an atomic compensation operation:

```text
Refund wallet
+
Record refund ledger event
+
Release/recover idempotency state
```

This avoids leaving the tenant permanently charged because of a transient Kafka failure.

---

# Kafka Architecture

Kafka provides the asynchronous backbone of the Gateway.

Example logical topics include:

```text
sms.tx.mtn
sms.tx.glo
sms.tx.airtel
sms.tx.9mobile
```

Additional topics can be used for:

```text
retry
DLQ
telemetry
email
```

The exact topic set should be managed centrally and versioned with the deployment configuration.

---

## Kafka Producer Durability

The producer is configured with:

```yaml
acks: all
enable.idempotence: true
max.in.flight.requests.per.connection: 5
```

This is preferable to the previous:

```text
acks=1
```

configuration for a financial/charging-sensitive messaging path.

---

## Kafka Compression

The producer uses:

```text
LZ4
```

Compression reduces network bandwidth and broker storage pressure while maintaining good throughput.

---

# Carrier Routing

The gateway supports:

```text
MTN
GLO
AIRTEL
9MOBILE
```

Carrier resolution uses prefix information.

Where available, MNP data stored in Redis should be treated as authoritative.

A local Nigerian prefix fallback table is used when MNP information is unavailable.

Conceptually:

```text
MSISDN
  │
  ▼
MNP lookup
  │
  ├── Found ───────► MNP carrier
  │
  └── Not found
          │
          ▼
   Prefix fallback
          │
          ▼
      Carrier
```

Unknown carrier behavior should be explicitly controlled and should not silently route to a default carrier in production.

---

# SMPP Processing

SMPP is responsible for actual carrier submission.

Each configured carrier has:

```text
bindId
carrier
host
port
systemId
password
maxTps
windowSize
```

Example:

```yaml
gateway:
  smpp:
    binds:
      - bindId: mtn_ng_trx_01
        carrier: MTN
        host: 10.240.10.11
        port: 2775
        systemId: ${MTN_SYS_ID}
        password: ${MTN_SYS_PASS}
        maxTps: 500
        windowSize: 100
```

---

## SMPP Window

The SMPP window controls how many submissions can be outstanding before responses are required.

For example:

```text
windowSize = 100
```

means up to approximately 100 in-flight operations may exist for that bind, subject to the implementation and carrier behavior.

---

## SMPP TPS

Each carrier can have its own TPS limit.

Example:

```text
MTN       500 TPS
GLO       400 TPS
AIRTEL    500 TPS
9MOBILE   500 TPS
```

These values are configuration examples and must be aligned with the actual carrier agreements and assigned SMPP limits.

---

# DLR Processing

Delivery receipts are correlated with the original message.

The refactored implementation improves DLR processing by:

- storing the original traffic type
- avoiding a hard-coded `TRANSACTIONAL` value
- extracting actual carrier error codes
- avoiding a false `DELIVERED` result when status is missing
- validating UUID correlation data
- using typed collections

A missing carrier status is represented as:

```text
UNKNOWN
```

rather than being incorrectly interpreted as:

```text
DELIVERED
```

---

# Telemetry

Telemetry represents the operational and delivery lifecycle of messages.

Example lifecycle:

```text
ACCEPTED
   │
   ▼
QUEUED
   │
   ▼
SUBMITTED
   │
   ▼
DELIVERED
```

Failure states can include:

```text
REJECTED
FAILED
EXPIRED
UNKNOWN
```

Telemetry should contain sufficient information to correlate:

- tenant
- message
- carrier
- traffic type
- timestamp
- status
- error code
- SMPP response
- correlation ID

---

# ClickHouse

ClickHouse is used for telemetry storage.

The Gateway batches telemetry before inserting it into ClickHouse.

Conceptually:

```text
SMPP/DLR Events
      │
      ▼
TelemetryEvent
      │
      ▼
In-memory batch
      │
      ▼
ClickHouseBatchSink
      │
      ▼
ClickHouse
```

---

## ClickHouse Failure Handling

Previously, a failed insertion could result in the in-memory batch being discarded.

The refactored implementation requeues failed batches.

Therefore:

```text
ClickHouse unavailable
        │
        ▼
Insert fails
        │
        ▼
Batch requeued
        │
        ▼
Retry on next flush
```

The application also attempts to flush pending telemetry during shutdown.

---

# Retry and DLQ

Messages that cannot be delivered successfully can be scheduled for retry.

The retry lifecycle is:

```text
Initial delivery
       │
       ▼
Temporary failure
       │
       ▼
Retry scheduler
       │
       ▼
Kafka retry topic
       │
       ▼
Carrier consumer
```

If retry limits are exceeded:

```text
Retry exhausted
       │
       ▼
DLQ
```

---

## Retry Publication Failure

A retry item is removed from its due queue only when the application has successfully handled the publication operation.

If Kafka publication fails, the retry item is rescheduled.

This prevents:

```text
Remove retry
   ↓
Kafka fails
   ↓
Retry disappears
```

---

# Email Processing

Email delivery is asynchronous.

The architecture uses:

```text
EmailDispatchWorker
        │
        ▼
EmailDispatchService
        │
        ▼
SMTP / Amazon SES
```

Resilience4j is applied through a separate Spring-managed service.

This is important because Spring AOP does not intercept a method when it is invoked directly from another method on the same object.

The refactor therefore avoids ineffective self-invocation such as:

```text
this.sendEmail()
```

when circuit-breaker behavior is required.

---

# Redis TPS Limiting

The refactored implementation uses a rolling one-second Redis sorted-set window.

Conceptually:

```text
Current timestamp
       │
       ▼
Remove entries older than 1 second
       │
       ▼
Count active entries
       │
       ▼
Count < TPS limit?
       │
   ┌───┴───┐
   │       │
  YES      NO
   │       │
   ▼       ▼
Allow    Reject
```

This is more accurate than using a simple per-second Redis key because requests around the boundary between two seconds can otherwise exceed the intended one-second rate.

---

# Wallet Reconciliation

Wallet reconciliation validates the relationship between:

```text
Wallet balance
+
Ledger stream
+
Consumer processing
```

Redis Stream length is **not** treated as the number of pending records.

Instead, consumer-group pending information is used to identify messages awaiting processing.

This distinction is important because:

```text
Stream length
=
all retained records
```

whereas:

```text
Consumer pending
=
records delivered to a consumer but not acknowledged
```

---

# Observability

The application exposes Spring Boot Actuator endpoints.

Configured endpoints include:

```text
health
info
prometheus
```

The health endpoint supports Kubernetes probes.

Metrics can be scraped by Prometheus.

---

# Project Structure

```text
gateway/
│
├── 01-base-config.yaml
├── 02-ingestion-api.yaml
├── 03-worker-deployment.yaml
├── 04-keda-autoscaler.yaml
├── 05-prometheus-alerts.yaml
│
├── compose.yaml
├── build.gradle
├── settings.gradle
├── gradlew
├── gradlew.bat
├── .gitignore
│
├── src/
│   ├── main/
│   │   ├── java/
│   │   │   └── com/gateway/gateway/
│   │   │       ├── billing/
│   │   │       ├── config/
│   │   │       ├── email/
│   │   │       ├── ingestion/
│   │   │       ├── metrics/
│   │   │       ├── model/
│   │   │       ├── redis/
│   │   │       ├── retry/
│   │   │       ├── smpp/
│   │   │       └── telemetry/
│   │   │
│   │   └── resources/
│   │       └── application.yaml
│   │
│   └── test/
│       ├── java/
│       │   └── com/gateway/gateway/
│       │       ├── GatewayApplicationTests.java
│       │       ├── GatewayEndToEndIntegrationTest.java
│       │       ├── IngestionControllerUnitTest.java
│       │       ├── RetryDlqProcessorUnitTest.java
│       │       └── SmppSessionUnitTest.java
│       │
│       └── resources/
│           └── application-test.yaml
│
└── REFACTOR_REVIEW.md
```

---

# Technology Stack

| Component | Technology |
|---|---|
| Language | Java 21 |
| Framework | Spring Boot 4.2.0 |
| Build | Gradle |
| HTTP | Spring MVC |
| Messaging | Apache Kafka |
| Cache/state | Redis |
| Database | PostgreSQL |
| Analytics | ClickHouse |
| SMS protocol | SMPP |
| Resilience | Resilience4j |
| Metrics | Micrometer / Prometheus |
| Containerization | Docker |
| Orchestration | Kubernetes |
| Autoscaling | KEDA |
| Testing | JUnit 5 / Spring Boot Test |
| Integration testing | Testcontainers |

---

# Prerequisites

For local development install:

- Java 21
- Docker
- Docker Compose
- Git
- Gradle or use the included Gradle wrapper

For integration tests:

- Docker daemon
- Network access to retrieve Maven/Gradle dependencies

For Kubernetes deployment:

- Kubernetes cluster
- `kubectl`
- KEDA installed
- Prometheus-compatible monitoring stack

---

# Configuration

The primary configuration file is:

```text
src/main/resources/application.yaml
```

The current configuration includes:

```yaml
spring:
  application:
    name: gateway
```

Java virtual threads are enabled:

```yaml
spring:
  threads:
    virtual:
      enabled: true
```

---

# PostgreSQL Configuration

Example:

```yaml
spring:
  datasource:
    url: jdbc:postgresql://localhost:5432/gateway
    username: postgres
    password: ${PG_PASSWORD:postgres}
```

The Hikari connection pool is configured with:

```yaml
maximum-pool-size: 20
```

For production, credentials must be supplied through a secure secret mechanism.

Do not commit production passwords to Git.

---

# Redis Configuration

The application expects Redis Cluster configuration:

```yaml
spring:
  data:
    redis:
      cluster:
        nodes: ${REDIS_CLUSTER_NODES:redis-node-1:6379,redis-node-2:6379,redis-node-3:6379}
```

The Redis configuration also includes:

```yaml
max-redirects: 3
```

and Lettuce connection pooling.

---

# Kafka Configuration

Example:

```yaml
spring:
  kafka:
    bootstrap-servers: kafka-1:9092,kafka-2:9092,kafka-3:9092
```

Producer durability:

```yaml
producer:
  acks: all
```

Idempotence:

```yaml
properties:
  enable.idempotence: true
```

Compression:

```yaml
compression-type: lz4
```

Batching:

```yaml
batch-size: 131072
linger.ms: 10
```

Delivery timeout:

```yaml
delivery.timeout.ms: 120000
```

---

# Environment Variables

The following environment variables are used by the application.

## Database

```text
PG_PASSWORD
```

Example:

```bash
export PG_PASSWORD='change-me'
```

---

## Redis

```text
REDIS_CLUSTER_NODES
REDIS_CLUSTER_MAX_REDIRECTS
```

Example:

```bash
export REDIS_CLUSTER_NODES='redis-node-1:6379,redis-node-2:6379,redis-node-3:6379'
```

---

## Kafka

```text
KAFKA_SECURITY_PROTOCOL
KAFKA_SASL_MECHANISM
KAFKA_SASL_USERNAME
KAFKA_SASL_PASSWORD
```

For a secured Kafka environment, configure these values using Kubernetes Secrets or an equivalent secret manager.

---

## Email / SES

```text
SES_SMTP_USER
SES_SMTP_PASS
```

---

## SMPP

MTN:

```text
MTN_SYS_ID
MTN_SYS_PASS
```

GLO:

```text
GLO_SYS_ID
GLO_SYS_PASS
```

AIRTEL:

```text
AIRTEL_SYS_ID
AIRTEL_SYS_PASS
```

9MOBILE:

```text
9MOBILE_SYS_ID
9MOBILE_SYS_PASS
```

---

# Local Development

Clone the repository:

```bash
git clone <repository-url>
cd gateway
```

Make the Gradle wrapper executable on Linux/macOS:

```bash
chmod +x gradlew
```

Build the project:

```bash
./gradlew clean build
```

Run the application:

```bash
./gradlew bootRun
```

On Windows:

```cmd
gradlew.bat clean build
```

and:

```cmd
gradlew.bat bootRun
```

---

# Running with Gradle

Clean:

```bash
./gradlew clean
```

Compile:

```bash
./gradlew compileJava
```

Compile tests:

```bash
./gradlew testClasses
```

Run tests:

```bash
./gradlew test
```

Build:

```bash
./gradlew build
```

Run application:

```bash
./gradlew bootRun
```

---

# Running Tests

Unit tests are located under:

```text
src/test/java/com/gateway/gateway
```

Current test classes include:

```text
GatewayApplicationTests
GatewayEndToEndIntegrationTest
IngestionControllerUnitTest
RetryDlqProcessorUnitTest
SmppSessionUnitTest
```

Run the complete test suite:

```bash
./gradlew clean test
```

---

# Integration Testing

The end-to-end integration test uses Testcontainers.

The integration environment can include:

- Kafka
- PostgreSQL
- ClickHouse
- other required infrastructure

The project uses Testcontainers 2.x dependencies.

The Kafka integration test uses a replication factor compatible with a single Kafka container.

This avoids attempting to create three-way replicated topics against a single broker.

---

# Docker Compose

The project contains:

```text
compose.yaml
```

Docker Compose is intended to simplify local infrastructure setup.

Start infrastructure:

```bash
docker compose up -d
```

Check running containers:

```bash
docker compose ps
```

Stop infrastructure:

```bash
docker compose down
```

For persistent local development data:

```bash
docker compose down -v
```

Use the final command carefully because it removes associated volumes.

---

# Kubernetes Deployment

Kubernetes configuration is separated into multiple files.

## Base Configuration

```text
01-base-config.yaml
```

Contains common configuration.

---

## Ingestion API

```text
02-ingestion-api.yaml
```

Defines the API deployment/service configuration.

The ingestion API should remain independently scalable from the SMPP delivery workers.

---

## Worker Deployment

```text
03-worker-deployment.yaml
```

Defines the asynchronous worker deployment.

Workers process Kafka messages and interact with the carrier/SMPP layer.

---

## KEDA Autoscaler

```text
04-keda-autoscaler.yaml
```

Defines event-driven autoscaling based on Kafka workload.

---

## Prometheus Alerts

```text
05-prometheus-alerts.yaml
```

Contains Prometheus alert definitions for operational conditions.

---

# Kubernetes Deployment Commands

Apply the base configuration:

```bash
kubectl apply -f 01-base-config.yaml
```

Deploy ingestion:

```bash
kubectl apply -f 02-ingestion-api.yaml
```

Deploy workers:

```bash
kubectl apply -f 03-worker-deployment.yaml
```

Configure KEDA:

```bash
kubectl apply -f 04-keda-autoscaler.yaml
```

Configure Prometheus alerts:

```bash
kubectl apply -f 05-prometheus-alerts.yaml
```

Check deployments:

```bash
kubectl get deployments
```

Check pods:

```bash
kubectl get pods
```

Check services:

```bash
kubectl get svc
```

Check KEDA resources:

```bash
kubectl get scaledobjects
```

---

# KEDA Autoscaling

The worker architecture is designed to scale based on Kafka workload.

Conceptually:

```text
Kafka backlog
     │
     ▼
KEDA
     │
     ▼
Worker replicas
     │
     ▼
Kafka consumers
```

Scaling must be coordinated with SMPP connection ownership.

See [Production Architecture Risks](#production-architecture-risks).

---

# Prometheus Alerts

Prometheus alerts should cover at least:

- API availability
- Kafka consumer lag
- Kafka producer failures
- wallet errors
- Redis failures
- SMPP bind failures
- SMPP submit failures
- DLR failures
- ClickHouse insertion failures
- telemetry backlog
- retry backlog
- DLQ growth
- worker saturation
- high API latency
- high error rates

The provided:

```text
05-prometheus-alerts.yaml
```

contains the project's configured alert rules.

---

# Health Checks

Spring Boot Actuator exposes health information.

Health endpoint:

```text
/actuator/health
```

Prometheus endpoint:

```text
/actuator/prometheus
```

Information endpoint:

```text
/actuator/info
```

Kubernetes health probes are enabled.

---

# API

The primary ingestion functionality is implemented by:

```text
IngestionController
```

The API accepts a dispatch request represented by:

```text
DispatchRequest
```

A successful request is accepted asynchronously.

Conceptually:

```http
POST /api/...
Content-Type: application/json
```

Request:

```json
{
  "..."
}
```

The exact request fields and endpoint mapping should be taken from the controller source and API deployment configuration.

The gateway should return an asynchronous acceptance response rather than waiting for final carrier delivery.

---

# HTTP Response Semantics

The intended processing model is:

```text
HTTP request accepted
        ↓
Wallet/accounting processed
        ↓
Kafka event published
        ↓
HTTP 202 Accepted
```

`202 Accepted` means:

> The Gateway has accepted the request for asynchronous processing.

It does **not** mean that the SMS has been delivered to the mobile subscriber.

Final delivery status is determined later through SMPP responses and DLRs.

---

# Operational Considerations

The Gateway contains several distributed systems components.

Production operations should therefore monitor:

```text
HTTP
Kafka
Redis
PostgreSQL
SMPP
ClickHouse
Kubernetes
KEDA
Prometheus
```

Failures in one component should not silently cause data loss.

---

# Production Architecture Risks

The following items remain important and should be addressed before high-scale production deployment.

---

## 1. SMPP Bind Duplication — HIGH

The current worker Deployment is horizontally scalable.

However, each worker pod can create the configured SMPP binds.

For example:

```text
4 worker pods
×
4 carrier binds
=
16 SMPP sessions
```

Increasing KEDA replicas can multiply the number of SMPP sessions.

This can cause:

- duplicate binds
- carrier session rejection
- credential conflicts
- excessive carrier connections
- unstable delivery behavior

### Recommended solution

Separate:

```text
Kafka message workers
```

from:

```text
SMPP connection ownership
```

A preferred architecture is:

```text
                         Kafka
                           │
                           ▼
                  ┌─────────────────┐
                  │ Message Workers │
                  └────────┬────────┘
                           │
                           ▼
                    Routing Layer
                           │
             ┌─────────────┼─────────────┐
             ▼             ▼             ▼
          MTN SMPP      GLO SMPP      AIRTEL SMPP
             │             │             │
             └─────────────┴─────────────┘
```

SMPP bind ownership should be explicitly controlled.

A StatefulSet or dedicated SMPP worker architecture can be used.

---

# HTTP Acceptance / Transaction Boundary

The current ingestion API returns HTTP 202 after the Kafka publication process is initiated.

Although Kafka failure compensation has been added, there remains a distributed transaction boundary between:

```text
HTTP acceptance
Redis wallet state
Kafka publication
```

A stronger production architecture would use a durable outbox or equivalent pattern:

```text
HTTP
 │
 ▼
Database/Redis durable transaction
 │
 ▼
Outbox
 │
 ▼
Kafka publisher
 │
 ▼
Kafka
```

This reduces the remaining possibility of inconsistency between the accepted request and durable event publication.

---

# ClickHouse Delivery Semantics

Telemetry is currently buffered and requeued after failed ClickHouse insertion.

This provides at-least-once behavior at the application buffer boundary.

However, if ClickHouse successfully receives a batch and the application does not receive the corresponding acknowledgement, the same batch can potentially be retried.

This can produce duplicates.

For strict telemetry correctness, use an event ID and an appropriate ClickHouse deduplication strategy.

---

# SMPP Encoding

SMPP message encoding requires further carrier-specific validation.

The current codec should not be assumed to provide complete GSM 03.38 compatibility for all international or non-ASCII messages.

Production support should explicitly address:

- GSM-7
- GSM 03.38 extension table
- UCS-2
- multipart SMS
- UDH
- concatenated SMS
- `data_coding`
- `esm_class`
- segment counting
- carrier-specific restrictions

This should be treated as a dedicated protocol interoperability project.

---

# DLR Webhooks

DLR webhook delivery currently executes asynchronously.

A failed webhook is logged.

For mission-critical customer callbacks, a durable webhook queue is recommended.

Recommended architecture:

```text
DLR
 │
 ▼
Webhook Outbox
 │
 ▼
Webhook Worker
 │
 ├── Retry
 ├── Timeout
 ├── Circuit Breaker
 └── DLQ
```

Each webhook should also include an idempotency key.

---

# Security Considerations

## Secrets

Never commit:

```text
database passwords
Kafka credentials
SMPP passwords
SMTP passwords
API keys
private keys
```

to source control.

Use:

- Kubernetes Secrets
- Vault
- cloud secret manager
- external secret operator

as appropriate.

---

## Kafka Security

Production Kafka should use an authenticated and encrypted connection.

For example:

```text
SASL_SSL
```

rather than:

```text
PLAINTEXT
```

when supported by the deployment.

---

## Redis Security

Production Redis should use:

- authentication
- TLS where required
- network policies
- restricted access
- least-privilege credentials

---

## SMPP Security

SMPP credentials should be injected using secure configuration.

Carrier IPs should be restricted using:

- network policies
- firewall rules
- private networking

where possible.

---

## Actuator Security

Do not expose all Actuator endpoints publicly.

Only expose required endpoints such as:

```text
health
info
prometheus
```

and protect them at the network or application layer.

---

# Performance Considerations

The application is designed for high-throughput processing.

Important performance controls include:

## Kafka

```text
batch-size
linger.ms
compression
acks
idempotence
in-flight requests
```

## Redis

```text
connection pooling
atomic Lua operations
rolling TPS limiter
Redis Streams
```

## SMPP

```text
window size
carrier TPS
connection pooling
async response handling
```

## ClickHouse

```text
batch inserts
buffering
retry
```

## Java

Java 21 virtual threads are enabled:

```yaml
spring:
  threads:
    virtual:
      enabled: true
```

Virtual threads are particularly useful for blocking I/O workloads, but they do not eliminate the need to control external system concurrency.

---

# Telemetry Delivery Guarantees

The telemetry path should be understood as:

```text
SMPP/DLR
   │
   ▼
TelemetryEvent
   │
   ▼
In-memory batch
   │
   ├── success ──► ClickHouse
   │
   └── failure ──► requeue
```

The refactor prevents a failed ClickHouse insertion from immediately discarding the batch.

However, in-memory buffering is not equivalent to durable storage.

A process crash before the telemetry batch is persisted can still result in loss.

For critical telemetry, use a durable Kafka telemetry topic or equivalent durable queue before ClickHouse.

---

# Known Limitations

The following limitations remain intentionally visible:

1. SMPP bind ownership requires a second-stage architecture redesign for aggressive horizontal scaling.
2. HTTP ingestion does not yet implement a complete transactional outbox architecture.
3. ClickHouse telemetry can require deduplication for exactly-once analytical semantics.
4. SMPP encoding/segmentation requires further carrier interoperability work.
5. DLR webhooks are not yet backed by a durable webhook retry queue.
6. Full Gradle verification could not be completed in the review environment because external Gradle dependency/network access was unavailable.

---

# Refactoring Summary

The refactoring addressed the following areas.

## Compile Issues

Fixed malformed generic declarations such as:

```text
ResponseEntity>
List>
```

and added missing Testcontainers dependencies.

---

## Wallet Consistency

Before:

```text
Deduct wallet
     ↓
Publish Kafka
     ↓
Ledger may not be recorded
```

After:

```text
Atomic wallet mutation
+
Ledger event
     ↓
Kafka
     ↓
Failure compensation when required
```

---

## Kafka Durability

Changed from:

```text
acks=1
```

to:

```text
acks=all
enable.idempotence=true
```

---

## Telemetry Reliability

Changed from:

```text
ClickHouse failure
       ↓
batch discarded
```

to:

```text
ClickHouse failure
       ↓
batch requeued
       ↓
future retry
```

---

## DLR Accuracy

Improved:

- traffic type
- error code extraction
- missing status handling
- metadata validation
- typed collections

---

## 9MOBILE Support

Added proper transactional topic/listener support for:

```text
sms.tx.9mobile
```

and improved carrier routing fallback behavior.

---

## SMPP Metrics

Connected:

```text
SmppMetricsRecorder
```

to SMPP session activity.

Metrics include:

- bind state
- in-flight utilization
- submit response count
- submission latency

---

## Retry Reliability

Before:

```text
Retry item removed
      ↓
Kafka fails
      ↓
Retry lost
```

After:

```text
Retry item claimed
      ↓
Kafka fails
      ↓
Retry rescheduled
```

---

## Redis Consumer Groups

Improved stream initialization to support consumer-group creation when the stream does not yet exist.

---

## Redis Reconciliation

Changed reconciliation from relying on:

```text
stream size
```

to consumer-group pending state.

---

## TPS Limiting

Replaced a simple second-key approach with a rolling one-second Redis sorted-set window.

---

## Email Circuit Breaker

Moved the circuit-breaker-protected operation into:

```text
EmailDispatchService
```

so that Spring AOP can correctly intercept the call.

---

## Dependency Cleanup

Removed unused dependencies and added dependencies required by the current implementation and integration tests.

The resulting dependency set includes:

```text
Spring Web
Spring Kafka
Spring Data Redis
Spring JDBC
Spring Mail
Spring Validation
Spring Actuator
Spring AOP
Resilience4j
ClickHouse JDBC
PostgreSQL
Testcontainers
```

---

# Validation

The refactor included static inspection of:

- Java source
- Java tests
- Gradle configuration
- application configuration
- Kubernetes YAML
- Docker Compose configuration

The following validation activities were performed:

- malformed generic declarations reviewed/fixed
- Java source structure reviewed
- YAML files parsed/reviewed
- Gradle dependencies reviewed
- Testcontainers dependencies reviewed
- integration-test configuration reviewed
- Kafka test replication configuration reviewed
- SMPP bind initialization reviewed
- ingestion/wallet flow reviewed
- DLR telemetry flow reviewed
- ClickHouse failure handling reviewed
- retry flow reviewed

The complete Gradle test suite could not be executed in the review environment because the Gradle wrapper attempted to obtain Gradle from the external Gradle distribution service and external network access was unavailable.

Therefore the project should be considered:

```text
Static-refactor validated
+
Not fully CI/build verified
```

Run the following in an environment with dependency and Docker access:

```bash
./gradlew clean test
```

---

# Recommended Production Roadmap

## Phase 1 — Build and Test Verification

Run:

```bash
./gradlew clean test
```

Then resolve any environment-specific compilation or integration failures.

---

## Phase 2 — Load Testing

Test at progressively higher throughput:

```text
100 TPS
500 TPS
1,000 TPS
2,000 TPS
5,000 TPS
10,000 TPS
```

Measure:

- HTTP latency
- Kafka producer latency
- Kafka consumer lag
- Redis latency
- SMPP throughput
- ClickHouse throughput
- CPU
- memory
- GC
- connection counts

---

## Phase 3 — Carrier Testing

Test independently against each carrier:

```text
MTN
GLO
AIRTEL
9MOBILE
```

Validate:

- bind
- submit_sm
- submit_sm_resp
- DLR
- error codes
- throttling
- reconnect
- timeout
- window behavior
- encoding
- multipart messages

---

## Phase 4 — SMPP Ownership Redesign

Before enabling aggressive KEDA scale-out:

```text
Separate SMPP bind workers
from
Kafka message workers
```

This is the most important architectural change remaining.

---

## Phase 5 — Durable Outbox

Introduce:

```text
HTTP
 ↓
Durable transaction
 ↓
Outbox
 ↓
Kafka
```

This will strengthen the ingestion consistency model.

---

## Phase 6 — Durable Telemetry

Prefer:

```text
SMPP/DLR
   ↓
Kafka telemetry topic
   ↓
Telemetry consumer
   ↓
ClickHouse
```

instead of relying exclusively on an in-memory telemetry buffer.

---

## Phase 7 — Durable Webhooks

Implement:

```text
DLR
 ↓
Webhook Outbox
 ↓
Webhook Worker
 ↓
Customer endpoint
```

with:

- retry
- timeout
- circuit breaker
- idempotency
- DLQ

---

# Troubleshooting

## Gradle Cannot Download Dependencies

Run:

```bash
./gradlew clean test
```

If dependency resolution fails, verify:

```text
Internet access
Maven Central access
Gradle distribution access
Proxy configuration
JAVA_HOME
```

---

## Docker/Testcontainers Failure

Verify:

```bash
docker version
```

and:

```bash
docker ps
```

Testcontainers requires access to a Docker-compatible runtime.

---

## Kafka Connection Failure

Verify:

```text
spring.kafka.bootstrap-servers
```

and check:

```bash
kafka broker availability
network connectivity
authentication
SASL configuration
```

---

## Redis Connection Failure

Verify:

```text
REDIS_CLUSTER_NODES
```

and ensure all cluster nodes are reachable.

Check:

```text
DNS
ports
authentication
TLS
cluster topology
```

---

## SMPP Bind Failure

Check:

```text
carrier host
carrier port
systemId
password
bind mode
firewall
network route
carrier account status
```

Also check whether another worker already owns the same SMPP bind.

---

## ClickHouse Failure

Check:

```text
gateway.clickhouse.url
```

and verify ClickHouse availability.

Telemetry batches should be requeued after transient insertion failures.

Monitor telemetry backlog carefully.

---

## High Kafka Consumer Lag

Check:

```text
worker replica count
consumer group
partition count
SMPP throughput
carrier TPS
SMPP window size
Redis latency
```

Increasing Kubernetes replicas without increasing Kafka partitions will not necessarily increase consumer parallelism.

---

# Recommended Operational Dashboard

A production dashboard should include:

## API

```text
Request rate
Success rate
4xx rate
5xx rate
P50 latency
P95 latency
P99 latency
```

## Kafka

```text
Producer rate
Producer failures
Consumer rate
Consumer lag
Retry backlog
DLQ rate
```

## Redis

```text
Latency
Connections
CPU
Memory
Command rate
Errors
```

## Wallet

```text
Deduction rate
Refund rate
Insufficient balance
Ledger backlog
Reconciliation failures
```

## SMPP

```text
Bind status
Submit rate
Submit failures
Window utilization
Response latency
Reconnect count
DLR rate
```

## ClickHouse

```text
Insert rate
Insert failures
Batch size
Telemetry backlog
Query latency
```

---

# Production Readiness Checklist

Before production deployment, verify:

- [ ] `./gradlew clean test` passes
- [ ] Docker/Testcontainers integration tests pass
- [ ] Kafka replication is configured appropriately
- [ ] Kafka authentication and encryption are enabled
- [ ] Redis Cluster is production-ready
- [ ] PostgreSQL is highly available
- [ ] ClickHouse is production-ready
- [ ] SMPP credentials are stored securely
- [ ] SMPP bind ownership is explicitly controlled
- [ ] Carrier TPS limits are confirmed
- [ ] SMPP encoding has been carrier-tested
- [ ] DLR handling has been carrier-tested
- [ ] Retry limits are configured
- [ ] DLQ monitoring is enabled
- [ ] Wallet reconciliation is scheduled
- [ ] Prometheus scraping is enabled
- [ ] Alerts are configured
- [ ] API authentication/authorization is configured
- [ ] Actuator endpoints are protected
- [ ] Kubernetes network policies are configured
- [ ] Secrets are externalized
- [ ] Load testing has been completed
- [ ] Failure/recovery testing has been completed
- [ ] Disaster recovery procedures are documented
- [ ] Customer webhook retry architecture is production-ready
- [ ] Durable telemetry architecture is implemented for critical events

---

# Final Architecture Recommendation

For a high-volume production deployment, the target architecture should evolve toward:

```text
                         ┌─────────────────────┐
                         │   API Gateway/LB    │
                         └──────────┬──────────┘
                                    │
                                    ▼
                         ┌─────────────────────┐
                         │ Ingestion API Pods  │
                         └──────────┬──────────┘
                                    │
                         ┌──────────┴──────────┐
                         │                     │
                         ▼                     ▼
                    ┌─────────┐          ┌────────────┐
                    │ Redis   │          │ Durable    │
                    │ Wallet  │          │ Outbox     │
                    └─────────┘          └─────┬──────┘
                                                │
                                                ▼
                                         ┌────────────┐
                                         │   Kafka    │
                                         └─────┬──────┘
                                               │
                         ┌─────────────────────┼─────────────────────┐
                         │                     │                     │
                         ▼                     ▼                     ▼
                  ┌────────────┐       ┌────────────┐        ┌────────────┐
                  │ SMS Worker │       │ Retry/DLQ  │        │ Telemetry  │
                  │ Consumers  │       │ Workers    │        │ Consumers  │
                  └─────┬──────┘       └────────────┘        └──────┬─────┘
                        │                                           │
                        ▼                                           ▼
                 ┌─────────────┐                             ┌────────────┐
                 │ SMPP Router │                             │ ClickHouse │
                 └──────┬──────┘                             └────────────┘
                        │
             ┌──────────┼──────────┬──────────┐
             ▼          ▼          ▼          ▼
           MTN        GLO       AIRTEL     9MOBILE
           SMPP       SMPP        SMPP       SMPP
             │          │          │          │
             └──────────┴──────────┴──────────┘
                              │
                              ▼
                             DLR
                              │
                 ┌────────────┼─────────────┐
                 ▼            ▼             ▼
              Redis      Telemetry       Webhook
            Correlation    Kafka           Queue
```

The key design principle is to keep **ingestion, accounting, carrier delivery, retries, telemetry, and external callbacks independently scalable and failure-isolated**, while maintaining strong consistency for wallet charging and durable messaging for business-critical events.

---

# License

Add the project's applicable license here before public or commercial distribution.

If this is proprietary software, replace this section with the organization's approved proprietary software notice.

---

# Maintainer

**Gateway Engineering Team**

For production changes, all changes to:

- wallet/accounting behavior
- Kafka delivery semantics
- SMPP protocol behavior
- carrier routing
- DLR processing
- retry policies
- telemetry semantics
- Kubernetes scaling

should undergo code review and integration/load testing before deployment.