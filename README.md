# event-dispatcher

A reliable webhook delivery platform. Client applications register HTTP endpoints and publish
events through an API; event-dispatcher delivers every event to every subscribed endpoint with
signed requests, retries failures with exponential backoff and jitter, parks exhausted
deliveries in a dead letter queue, and records every attempt so nothing is lost silently.

## The problem

Sending a webhook looks like one `fetch` call. In production it is not:

- The receiver is down, slow, or returns `500`. Who retries, and how often?
- Your service crashes after saving an event but before sending it. Is the event lost?
- A retry storm hammers an endpoint that is already struggling.
- The receiver gets the same event twice. Can it tell?
- A customer asks "did you send it?" and you have no record.

event-dispatcher solves these with well-known reliability patterns: the transactional outbox,
durable queues, retries with backoff, dead letter queues, idempotency keys, HMAC signatures,
and a full delivery log.

## Architecture

```mermaid
flowchart LR
    Client[Client app] -->|POST /events| API[API<br/>apps/api]
    API -->|single transaction| DB[(PostgreSQL<br/>events + outbox)]
    Publisher[Outbox publisher<br/>apps/publisher] -->|poll unpublished rows| DB
    Publisher -->|publish| MQ{{RabbitMQ}}
    MQ --> Worker[Delivery worker<br/>apps/worker]
    Worker -->|signed HTTP POST| Endpoint[Subscriber endpoint]
    Worker -->|record attempt| DB
    Worker -->|failure| Retry[Retry queues<br/>TTL + DLX]
    Retry -->|after delay| MQ
    Worker -->|max attempts reached| DLQ[Dead letter queue]
```

## Delivery flow

1. The client calls `POST /events`. The API writes the event and an outbox row in **one
   transaction**, so either both exist or neither does.
2. The **outbox publisher** reads unpublished outbox rows, publishes them to RabbitMQ, and marks
   them as published.
3. Each message is one **delivery** (one event to one endpoint), so every endpoint retries
   independently. A **delivery worker** consumes it and sends a signed HTTP POST.
4. Every attempt is recorded (status code, latency, error).
5. On failure, the message goes to a **retry queue** with a delay (exponential backoff + jitter)
   and returns to the main queue when the delay expires.
6. After the maximum number of attempts, the message goes to the **dead letter queue** for
   inspection and manual replay.

## Tech stack

| Concern | Choice |
|---------|--------|
| Language | TypeScript on Node.js |
| API | Express |
| Database | PostgreSQL (`pg`, plain SQL migrations) |
| Broker | RabbitMQ (`amqplib`) |
| Tests | Vitest |
| Local infra | Docker Compose |
| Later | Kafka/Redpanda, React dashboard, Prometheus/Grafana |

## Roadmap

### Phase 1: MVP
- [x] Register endpoints
- [x] Publish events (event, deliveries and outbox in one transaction)
- [x] Outbox publisher with publisher confirms
- [x] Worker delivers over HTTP (manual ack after the attempt is stored)
- [x] Retries with exponential backoff + jitter (one TTL queue per tier, per-message jittered expiration)
- [x] Dead letter queue (exhausted deliveries and invalid messages)

### Phase 2: Robustness
- [ ] Idempotency keys
- [ ] HMAC signatures
- [ ] Per-tenant isolation and rate limiting
- [ ] Circuit breaker for failing endpoints

### Phase 3: Streaming
- [ ] Delivery results stream on Kafka/Redpanda
- [ ] Metrics/analytics consumer

### Phase 4: Dashboard
- [ ] Delivery history per event
- [ ] Manual replay

### Phase 5: Operations
- [ ] Prometheus/Grafana observability
- [ ] Chaos tests (kill workers/broker, prove no event is lost)
- [ ] Deploy on a VPS with Docker

## Running locally

> Work in progress. Today only the infrastructure runs.

```bash
npm install
cp .env.example .env
npm run infra:up      # PostgreSQL on :5432, RabbitMQ on :5672, management UI on :15672
```

## Design decisions

Decisions are recorded here as the project grows: the context, the options considered, and why
one was chosen.

<!-- Template:
### Decision title
- **Context**:
- **Options**:
- **Decision**:
- **Trade-offs**:
-->
