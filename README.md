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
    Dashboard[Dashboard<br/>apps/dashboard] -->|history + replay| API
    API -->|single transaction| DB[(PostgreSQL<br/>events + outbox)]
    Publisher[Outbox publisher<br/>apps/publisher] -->|poll unpublished rows| DB
    Publisher -->|publish| MQ{{RabbitMQ}}
    MQ --> Worker[Delivery worker<br/>apps/worker]
    Worker -->|signed HTTP POST| Endpoint[Subscriber endpoint]
    Worker -->|record attempt + result outbox| DB
    Publisher -->|relay results| Kafka{{Kafka<br/>delivery.results}}
    Kafka -->|consumer group metrics| Metrics[Metrics consumer<br/>apps/metrics]
    Metrics -->|hourly counters| DB
    Worker -->|failure| Retry[Retry queues<br/>TTL + DLX]
    Retry -->|after delay| MQ
    Worker -->|max attempts reached| DLQ[Dead letter queue]
    Prometheus[(Prometheus)] -.->|scrape /metrics| API & Publisher & Worker & MQ
    Grafana[Grafana] -.->|dashboards| Prometheus
```

## Delivery flow

1. The client calls `POST /events`. The API writes the event and an outbox row in **one
   transaction**, so either both exist or neither does.
2. The **outbox publisher** reads unpublished outbox rows, publishes them to RabbitMQ, and marks
   them as published.
3. Each message is one **delivery** (one event to one endpoint), so every endpoint retries
   independently. It goes to one of 8 **shard queues**, chosen by tenant, so one tenant's backlog
   does not delay tenants on other shards. A **delivery worker** consumes every shard and sends a
   signed HTTP POST.
4. Every attempt is recorded (status code, latency, error). In the same transaction the worker
   writes the attempt's result to a second outbox, and the publisher relays it to the Kafka topic
   `delivery.results`, keyed by tenant, for analytics consumers. The **metrics consumer** turns
   them into hourly counters per endpoint (attempts, successes, failures, dead deliveries,
   latency).
5. On failure, the message goes to a **retry queue** with a delay (exponential backoff + jitter)
   and returns to its shard queue when the delay expires.
6. After the maximum number of attempts, the delivery is marked `dead` and the message goes to
   the **dead letter queue**. `POST /deliveries/:id/replay` sends it again as a new delivery.

## Tech stack

| Concern | Choice |
|---------|--------|
| Language | TypeScript on Node.js |
| API | Express |
| Database | PostgreSQL (`pg`, plain SQL migrations) |
| Broker | RabbitMQ (`amqplib`) |
| Stream | Kafka in KRaft mode (`@confluentinc/kafka-javascript`) |
| Dashboard | React, Vite, TanStack Query, Tailwind CSS |
| Tests | Vitest (Testing Library and jsdom for the dashboard) |
| Rate limit store | PostgreSQL by default, or Redis (`redis`), chosen with `RATE_LIMITER` |
| Metrics | Prometheus (`prom-client` in each process) and Grafana |
| Local infra | Docker Compose |

## Roadmap

### Phase 1: MVP
- [x] Register endpoints
- [x] Publish events (event, deliveries and outbox in one transaction)
- [x] Outbox publisher with publisher confirms
- [x] Worker delivers over HTTP (manual ack after the attempt is stored)
- [x] Retries with exponential backoff + jitter (one TTL queue per tier, per-message jittered expiration)
- [x] Dead letter queue (exhausted deliveries and invalid messages)

### Phase 2: Robustness
- [x] Idempotency keys
- [x] HMAC signatures (Standard Webhooks headers, `webhook-id` for receiver-side deduplication)
- [x] Per-tenant rate limiting on publish (token bucket in Postgres)
- [x] Per-tenant isolation in delivery (tenants sharded over 8 queues)
- [x] Redis rate limiter, to compare with the Postgres one
- [x] Circuit breaker for failing endpoints

### Phase 3: Streaming
- [x] Delivery results stream on Kafka (result outbox in the attempt's transaction, relayed by the publisher)
- [x] Metrics consumer (consumer group, manual offset commits, deduplicated by `resultId`)

### Phase 4: Dashboard
- [x] Delivery history per event (`GET /events`, `GET /events/:id`, and the dashboard)
- [x] Manual replay (`POST /deliveries/:id/replay`, and a button on dead deliveries)

### Phase 5: Operations
- [x] Prometheus/Grafana observability
- [x] Chaos tests (kill workers/broker, prove no event is lost): `npm run chaos`, and a stale delivery sweep for messages the broker loses

## Running locally

Requires Node.js 22.18 or later and Docker.

### 1. Start the infrastructure

```bash
npm install
cp .env.example .env
npm run infra:up      # PostgreSQL :5432, RabbitMQ :5672 (UI :15672), Kafka :9092,
                      # Redis :6379, Prometheus :9090, Grafana :3001
npm run migrate       # create the tables
```

If your local broker predates the sharded queues (it has `deliveries.requested` without a shard
number), delete the old queues once; the processes recreate the new ones on startup. Messages
still in them are lost (their deliveries stay `pending`), so first stop the API and the
publisher and let the old worker empty them, or `--if-empty` refuses to delete a queue that
still holds messages:

```bash
for queue in deliveries.requested deliveries.retry.1 deliveries.retry.2 deliveries.retry.3 \
  deliveries.retry.4 deliveries.retry.5; do
  docker compose exec rabbitmq rabbitmqctl delete_queue --if-empty "$queue"
done
```

### 2. Start the processes

Each one in its own terminal:

```bash
npm run dev:api        # HTTP API on :3000
npm run dev:publisher  # moves outbox rows to RabbitMQ and delivery results to Kafka
npm run dev:worker     # delivers webhooks, retries failures, sends exhausted ones to the DLQ
npm run dev:metrics    # reads delivery results from Kafka into hourly metrics per endpoint
npm run dev:dashboard  # delivery history and replay at http://localhost:5173
```

The API, the publisher, and the worker also serve Prometheus metrics at `/metrics` on their own
ports: 9101, 9102, and 9103 (`API_METRICS_PORT`, `PUBLISHER_METRICS_PORT`, `WORKER_METRICS_PORT`).
A second worker on the same machine needs another port.

Rate limit buckets live in Postgres. To keep them in Redis instead, start the API with
`RATE_LIMITER=redis` (it reads `REDIS_URL`). The tests run both, so `npm test` needs `REDIS_URL`.

### 3. Send your first webhook

Create a tenant and keep the API key it prints (it is shown only once):

```bash
npm run tenant:create -- "Demo shop"
export KEY=ed_...     # the key printed above
```

Register an endpoint. For a public URL that shows incoming requests live, use
[webhook.site](https://webhook.site):

```bash
curl -sS -X POST localhost:3000/endpoints \
  -H "authorization: Bearer $KEY" -H "content-type: application/json" \
  -d '{"url": "https://webhook.site/<your-id>", "eventTypes": ["order.paid"]}'
```

Publish an event:

```bash
curl -sS -X POST localhost:3000/events \
  -H "authorization: Bearer $KEY" -H "content-type: application/json" \
  -d '{"type": "order.paid", "payload": {"orderId": 42}}'
```

To make a publish safe to retry (for example after a timeout, when you cannot tell whether it
was stored), send an `Idempotency-Key` header with a value you choose, unique per operation.
Sending the same key again returns the original event, with `Idempotent-Replayed: true`, instead
of creating a duplicate:

```bash
curl -sS -i -X POST localhost:3000/events \
  -H "authorization: Bearer $KEY" -H "content-type: application/json" \
  -H "idempotency-key: order-42-paid" \
  -d '{"type": "order.paid", "payload": {"orderId": 42}}'
```

Keys are 1 to 255 characters, scoped to your tenant, and never expire: never reuse one for a
different event. Reusing a key with a different type or payload returns `422`.

Publishing is rate limited per tenant: bursts of up to 100 requests, 50 per second sustained.
Over the limit the API answers `429` with a `Retry-After` header in seconds.

Within a second or two the request arrives at the endpoint with this body:

```json
{ "type": "order.paid", "timestamp": "2026-12-07T14:41:45.179Z", "data": { "orderId": 42 } }
```

and headers like these (see [Verifying webhooks](#verifying-webhooks)):

```
webhook-id: 3f0c1b0e-6a8f-4d43-9a57-0d4b8c2f9e11
webhook-timestamp: 1796731200
webhook-signature: v1,K5oZfzN95Z9UVu1EsfQmfVNQhnkZ2pj9o9NDN/H/pI4=
```

### 4. Watch it work

- **Logs**: the publisher logs `outbox batch published`; the worker logs `delivery succeeded`, or
  `delivery failed, retry scheduled` with the wait in `retryInMs`.
- **Database**: `docker compose exec postgres psql -U dispatcher -d event_dispatcher`, then look
  at `deliveries` (status and attempt count) and `delivery_attempts` (status code, duration,
  error of every attempt).
- **Broker**: the RabbitMQ UI at [localhost:15672](http://localhost:15672) (user and password
  `dispatcher`). Make the endpoint return an error to see the message wait in
  `deliveries.wait.1`, `.2`, and so on, and end in `deliveries.dead` after the last attempt. Each
  tenant's deliveries go through one of `deliveries.requested.0` to `.7`.
- **Dashboard**: open [localhost:5173](http://localhost:5173) and paste the tenant's API key to
  browse its events, see every attempt, and replay dead deliveries.
- **History**: `GET /events` lists your events, newest first, 50 per page; pass the `nextCursor`
  it returns as `?cursor=` to get the next page. `GET /events/<id>` shows every delivery of that
  event with all its attempts:

  ```sh
  curl -sS localhost:3000/events/<event id> -H "authorization: Bearer $API_KEY"
  ```
- **Replay**: a `dead` delivery can be sent again once the receiver is fixed. It becomes a new
  delivery with `replayOf` pointing at the dead one, and the history shows both:

  ```sh
  curl -sS -X POST localhost:3000/deliveries/<delivery id>/replay -H "authorization: Bearer $API_KEY"
  ```
- **Grafana**: open [localhost:3001](http://localhost:3001) for the "Event dispatcher" dashboard:
  attempts by result, success ratio, dead deliveries, endpoint latency, messages per RabbitMQ
  queue, outbox backlog, API traffic, and whether Prometheus can reach each process. Make an
  endpoint fail, or stop Kafka (`docker compose stop kafka`), and watch the lines move. Prometheus
  itself is at [localhost:9090](http://localhost:9090) (Status → Targets shows what it scrapes).
- **Metrics**: each process serves its numbers in the Prometheus text format:

  ```sh
  curl -sS localhost:9101/metrics | grep http_request_duration_seconds_count   # API requests
  curl -sS localhost:9102/metrics | grep outbox_                               # outbox backlog
  curl -sS localhost:9103/metrics | grep -E 'webhook_attempts|deliveries_dead' # deliveries
  ```
- **Circuit breaker**: after 5 failures in a row to the same endpoint, its attempts fail at once
  with the error `circuit open` (no HTTP request) for one minute, then one trial request decides
  whether it closes. See `consecutive_failures` and `circuit_open_until` in `endpoints`.

### 5. Run the tests

```bash
npm test              # needs the infrastructure up; uses a separate <db>_test database
npm run typecheck
```

### 6. Run the chaos tests

```bash
npm run chaos                       # every scenario, about 3 minutes
npm run chaos -- workers broker     # only some of them
```

The chaos runner starts the API, a publisher and three workers against their own database
(`<db>_chaos`) and RabbitMQ vhost (`chaos`), so development data is never touched. It acts as their
process supervisor, sends 200 events per scenario while it breaks something, and then checks that
every accepted event reached the receiver (a local server that fails the first request of about
one event in five, so retries happen too). Duplicates are counted, not failed.

| Scenario | What breaks |
|----------|-------------|
| `workers` | A random worker gets `SIGKILL` every 1.5 s |
| `publisher` | The publisher gets `SIGKILL` twice and stays down 3 s each time |
| `broker` | The RabbitMQ container is killed mid-run and started again |
| `message-loss` | The broker loses every queued message, twice (the queues are purged) |

It exits with 1 if any scenario fails. Killing the broker stops RabbitMQ for every vhost for a few
seconds, so stop your dev workers first if you mind their reconnect errors. Process logs go to a
temporary directory printed at the start.

## Verifying webhooks

Webhooks follow [Standard Webhooks](https://www.standardwebhooks.com), so receivers can verify
them with the official libraries in any language, or with a few lines of code. Every request
carries three headers:

| Header | Value |
|--------|-------|
| `webhook-id` | The event id. The same on every retry: use it to drop duplicates. |
| `webhook-timestamp` | Unix seconds of this attempt. Each retry gets a new one. |
| `webhook-signature` | `v1,` + base64 HMAC-SHA256 of `id.timestamp.body`, keyed with the endpoint secret. |

The secret is returned once by `POST /endpoints` (`whsec_...`); the key is the base64 part after
the prefix. A receiver in Node:

```ts
import { createHmac, timingSafeEqual } from "node:crypto";

function verifyWebhook(secret: string, headers: Record<string, string | undefined>, rawBody: string): boolean {
  const id = headers["webhook-id"];
  const timestamp = headers["webhook-timestamp"];
  const signatures = headers["webhook-signature"];
  if (!id || !timestamp || !signatures) return false;
  // Reject old (or non-numeric) timestamps so a captured webhook cannot be replayed later.
  if (!(Math.abs(Date.now() / 1000 - Number(timestamp)) <= 5 * 60)) return false;
  const key = Buffer.from(secret.slice("whsec_".length), "base64");
  const expected = createHmac("sha256", key).update(`${id}.${timestamp}.${rawBody}`).digest("base64");
  // The header may hold several space-separated signatures (e.g. during a secret rotation).
  return signatures.split(" ").some((signature) => {
    const [version, value] = signature.split(",");
    if (version !== "v1" || !value) return false;
    const a = Buffer.from(value);
    const b = Buffer.from(expected);
    return a.length === b.length && timingSafeEqual(a, b); // constant time: no timing leaks
  });
}
```

Verify the raw body exactly as received: parsing and re-serializing the JSON changes the bytes and
breaks the signature.

## Design decisions

Each decision records the context, the options considered, and why one was chosen. The guiding
rule across all of them: **a duplicate is acceptable, a silent loss is not.**

| # | Decision | Protects against |
|---|----------|------------------|
| 1 | [Transactional outbox](#1-transactional-outbox) | Losing an event when the process crashes between saving it and publishing it |
| 2 | [Polling publisher with publisher confirms](#2-polling-publisher-with-publisher-confirms) | Marking a message as sent when the broker never stored it |
| 3 | [Thin messages](#3-thin-messages) | Secrets in the broker, retries with stale data |
| 4 | [Fan-out at event time](#4-fan-out-at-event-time) | One failing endpoint delaying or duplicating deliveries to the others |
| 5 | [Manual ack after the outcome is stored](#5-manual-ack-after-the-outcome-is-stored) | Losing a delivery when a worker crashes mid-flight |
| 6 | [Retry queues per tier with jittered expiration](#6-retry-queues-per-tier-with-jittered-expiration) | Retry storms and head-of-line blocking |
| 7 | [Retry every non-2xx response](#7-retry-every-non-2xx-response) | Giving up on events a receiver would accept minutes later |
| 8 | [Dead letter queue through the main queue's DLX](#8-dead-letter-queue-through-the-main-queues-dlx) | Exhausted or invalid messages disappearing |
| 9 | [Crash-only processes](#9-crash-only-processes) | Half-broken processes that keep running after losing a dependency |
| 10 | [Integration tests against real infrastructure](#10-integration-tests-against-real-infrastructure) | Tests that pass while the reliability guarantees are broken |
| 11 | [Standard Webhooks signatures](#11-standard-webhooks-signatures) | Forged, altered, replayed, or duplicated webhooks at the receiver |
| 12 | [Idempotency keys on publish](#12-idempotency-keys-on-publish) | A client retry after a lost response creating the same event twice |
| 13 | [Circuit breaker per endpoint](#13-circuit-breaker-per-endpoint) | One failing endpoint using up worker capacity and delaying everyone else |
| 14 | [Token bucket rate limit in Postgres](#14-token-bucket-rate-limit-in-postgres) | One tenant flooding the API, the database, and the queues |
| 15 | [Delivery queues sharded by tenant](#15-delivery-queues-sharded-by-tenant) | One tenant's backlog delaying every other tenant's webhooks |
| 16 | [Kafka client: the official Confluent library](#16-kafka-client-the-official-confluent-library) | Building on an unmaintained client whose bugs break acks, ordering, or offsets |
| 17 | [Delivery results reach Kafka through a second outbox](#17-delivery-results-reach-kafka-through-a-second-outbox) | Losing a result when the worker crashes between Postgres and Kafka |
| 18 | [Metrics consumer: commit the offset after the result is counted](#18-metrics-consumer-commit-the-offset-after-the-result-is-counted) | Skipping or double counting results when the consumer crashes |
| 19 | [Keyset pagination for the delivery history](#19-keyset-pagination-for-the-delivery-history) | Pages that repeat or skip events while new ones arrive |
| 20 | [Replay as a new delivery from Postgres](#20-replay-as-a-new-delivery-from-postgres) | A replay that collides with the original's history, or is lost or duplicated |
| 21 | [Dashboard signs in with the tenant's API key](#21-dashboard-signs-in-with-the-tenants-api-key) | A browser-to-API setup that needs CORS or leaks the key beyond its tab |
| 22 | [Prometheus metrics on a private port, with few labels](#22-prometheus-metrics-on-a-private-port-with-few-labels) | Failures nobody notices until a tenant complains |
| 23 | [Rate limit in Redis as an option, failing open](#23-rate-limit-in-redis-as-an-option-failing-open) | Every publish adding a write to Postgres; a limiter outage stopping all publishing |
| 24 | [Chaos tests and a stale delivery sweep](#24-chaos-tests-and-a-stale-delivery-sweep) | A delivery stuck forever because the broker lost its message |

### 1. Transactional outbox
- **Context**: `POST /events` must store the event and tell RabbitMQ about it. No transaction
  spans both systems, so a crash between the two writes either loses the event (saved, never
  published) or delivers a phantom (published, then rolled back).
- **Options**: publish from the API after the commit; publish before the commit; write an outbox
  row in the same transaction and publish it from a separate process.
- **Decision**: outbox. The event, its deliveries, and one outbox row per delivery are written in
  one Postgres transaction. The API never talks to RabbitMQ.
- **Trade-offs**: delivery starts up to one poll interval later (1 s), and a crash after
  publishing but before marking the row publishes it again. Consumers must be idempotent (see 5).

### 2. Polling publisher with publisher confirms
- **Context**: something has to move outbox rows to RabbitMQ, and `publish()` alone only writes to
  a socket buffer: if the broker dies right after, the message is gone but looks sent.
- **Options**: polling with `SELECT ... FOR UPDATE SKIP LOCKED`; change data capture (Debezium,
  logical replication); Postgres `LISTEN/NOTIFY`.
- **Decision**: polling in batches of 100. Rows are marked published only after the broker
  confirms every message in the batch. `SKIP LOCKED` lets several publishers run without
  publishing the same rows. The exchange, queues, and bindings are declared before publishing,
  because RabbitMQ confirms and silently drops a message that matches no queue.
- **Trade-offs**: polling adds load and latency that CDC would avoid, but needs no extra
  infrastructure. The batch's transaction stays open while publishing; with 100 rows that is
  milliseconds.

### 3. Thin messages
- **Context**: the worker needs the endpoint URL, the payload, and the endpoint's signing secret.
- **Options**: put everything in the message; send only ids and load the rest from Postgres.
- **Decision**: a message is `{ "deliveryId": "..." }`. The worker reads everything else from
  Postgres when it processes the message.
- **Trade-offs**: one extra query per attempt. In exchange, secrets never travel through or rest in
  the broker, and a retry two hours later uses the current data.

### 4. Fan-out at event time
- **Context**: one event can go to several endpoints, and each endpoint fails independently.
- **Options**: one message per event, fanned out by the worker; one delivery row and one message
  per endpoint, created when the event is accepted.
- **Decision**: the API creates one delivery per active subscribed endpoint inside the event's
  transaction, in a single `INSERT ... SELECT`.
- **Trade-offs**: subscribers are fixed when the event is accepted, so an endpoint registered a
  second later does not receive it. In exchange, each delivery has its own status, attempts, and
  retries: a failing endpoint never delays or duplicates the others.

### 5. Manual ack after the outcome is stored
- **Context**: a worker can crash at any point while handling a message.
- **Options**: auto-ack on receipt; ack after the HTTP call; ack after the attempt is stored.
- **Decision**: the worker POSTs, stores the attempt and the delivery's new status in one
  transaction, and only then acks. A delivery already `succeeded` or `dead` is skipped, so
  duplicate messages send nothing. A prefetch of 5 per shard spreads messages across workers.
- **Trade-offs**: delivery is at-least-once. A crash after the POST but before storing the result
  sends the webhook twice. Receivers deduplicate with the `webhook-id` header, which is the same
  on every attempt (see decision 11).

### 6. Retry queues per tier with jittered expiration
- **Context**: a failed delivery must wait before the next attempt, with the wait growing each
  time (exponential backoff) and randomized (jitter), so 1000 deliveries that failed together do
  not retry together and knock the recovering endpoint over again.
- **Options**: a `next_attempt_at` column and a poller in Postgres; the RabbitMQ delayed-message
  plugin; one wait queue with per-message TTL; one TTL queue per backoff tier.
- **Decision**: one queue per tier (`deliveries.wait.1` to `.5`, base waits of 10 s, 1 min,
  5 min, 30 min, and 2 h, so 6 attempts over about 2.5 hours). Each message carries its own
  expiration of the base wait ±20%. Nobody consumes these queues; when a message expires its
  dead letter exchange routes it back to its shard queue (see 15). The attempt number comes from Postgres,
  not from message headers.
- **Trade-offs**: RabbitMQ only expires the message at the head of a queue, so a single shared
  wait queue would leave a 10 s retry stuck behind a 2 h one. Separate tiers bound that blocking
  to one tier's jitter window. Queue arguments cannot change once a queue exists, so changing
  the schedule in production needs RabbitMQ policies. The Postgres option is simpler to operate;
  this one keeps waiting messages out of the database and uses only broker features.

### 7. Retry every non-2xx response
- **Context**: in a typical API a 4xx means "your request is wrong, do not retry".
- **Options**: retry only network errors, timeouts, and 5xx; retry every non-2xx.
- **Decision**: every failed attempt is retryable, 4xx included, as Stripe, Svix, and GitHub do.
  A receiver's 404 or 401 is often a deploy or a configuration change in progress. Only our own
  invalid input (a malformed queue message) is permanent.
- **Trade-offs**: an endpoint that is truly gone receives all 6 attempts before the delivery is
  marked dead. The circuit breaker planned for phase 2 addresses that.

### 8. Dead letter queue through the main queue's DLX
- **Context**: retries must end, and what they leave behind must stay inspectable and replayable.
- **Options**: the worker publishes exhausted messages to a DLQ itself; the main queue declares a
  dead letter exchange and the worker rejects the message.
- **Decision**: after the last attempt the delivery is marked `dead` in Postgres and the message
  is rejected without requeue; the main queue's DLX moves it to `deliveries.dead`, with an
  `x-death` header recording why and when. Invalid messages take the same path.
- **Trade-offs**: one mechanism covers both cases with no extra publish. Replays start from
  Postgres, not from the DLQ (see 20), so the DLQ is an audit trail.

### 9. Crash-only processes
- **Context**: the publisher and the worker can lose RabbitMQ or Postgres at any moment.
- **Options**: reconnect and resume inside the process; exit and let the supervisor restart it.
- **Decision**: on a lost broker connection or an error they cannot handle, both processes exit
  with code 1. Nothing is lost: unpublished outbox rows stay pending and unacked messages return to
  the queue. On SIGTERM they stop taking work, finish what is in progress, and exit cleanly.
- **Trade-offs**: needs a supervisor (Docker restart policy, systemd). A message that always
  triggers the same unexpected error would make the worker restart in a loop; the log shows it.

### 10. Integration tests against real infrastructure
- **Context**: the interesting behavior lives in Postgres transactions, broker confirms, acks,
  dead lettering, and real HTTP. Mocks would test our assumptions about them, not the guarantees.
- **Options**: unit tests with mocked `pg`, `amqplib`, and `fetch`; integration tests against the
  Postgres and RabbitMQ from `compose.yaml` and a local HTTP receiver.
- **Decision**: integration tests. Failures are provoked for real: a Postgres trigger that breaks
  an insert, a publish to a missing exchange, an endpoint that hangs or redirects. Each
  reliability test was checked by breaking the code it protects and watching it fail.
- **Trade-offs**: tests need Docker running and take a few seconds instead of milliseconds. Test
  files run one at a time because they share the test database.

### 11. Standard Webhooks signatures
- **Context**: an endpoint is a public URL, so anyone can POST to it. The receiver needs to know
  that a webhook came from us, was not altered, is not an old one replayed, and is not a duplicate.
- **Options**: a static token in a header; our own HMAC scheme; the Standard Webhooks scheme.
- **Decision**: Standard Webhooks v1. HMAC-SHA256 of `id.timestamp.body` with a per-endpoint
  secret. `webhook-id` is the event id, constant across retries. `webhook-timestamp` is the time of
  each attempt, so every retry is signed again and passes the receiver's freshness check even
  hours later. The secret is read from Postgres by the worker and never goes through the broker
  or the logs.
- **Trade-offs**: a static token leaks once and works forever, and does not cover the body; a
  signature does both. The secret is stored retrievable, not hashed, because the worker needs it
  to sign; encryption at rest is a later improvement. Following the standard costs nothing and
  lets receivers use the official verifier libraries instead of ours.

### 12. Idempotency keys on publish
- **Context**: a client publishes an event and the response is lost (timeout, dropped
  connection). It cannot tell whether the event was stored, so it retries. Without protection the
  retry creates a second event with its own id, so receivers get two webhooks with different
  `webhook-id`s and cannot detect the duplicate.
- **Options**: check whether the key exists and then insert; a separate keys table with stored
  responses and expiry (like Stripe); a column on `events` with a unique index.
- **Decision**: an optional `Idempotency-Key` header stored on `events`, with a unique index on
  `(tenant_id, idempotency_key)`. The insert uses `ON CONFLICT DO NOTHING`, so the database is the
  arbiter: a second request with the same key waits for the first transaction and then finds its
  event. The response is rebuilt from the stored event, so a replay returns the same body, plus
  `Idempotent-Replayed: true`. A key reused with a different type or payload returns `422`; the
  payload is compared as `jsonb`, so key order does not matter.
- **Trade-offs**: check-then-insert is a race: two concurrent requests both see "not used yet"
  and both insert (a test forces that overlap with a slow insert trigger and fails if it happens).
  Storing the key on `events` means keys never expire and each one can be used once, forever;
  expiring keys would need a separate table and a cleanup job, which is not worth it yet.

### 13. Circuit breaker per endpoint
- **Context**: an endpoint that is down or hangs makes every attempt wait for the 10 s timeout.
  Those attempts hold worker slots (prefetch), so deliveries to healthy endpoints wait behind
  them, and we keep loading a receiver that is trying to recover.
- **Options**: breaker state in each worker's memory; in Redis; in Postgres. When the circuit is
  open: put the delivery back without counting an attempt, or count a failed attempt.
- **Decision**: state in Postgres, on `endpoints`, shared by all workers. After 5 consecutive
  failures the circuit opens for 1 minute: attempts fail at once with `circuit open`, are
  recorded, and retried on the normal schedule. When the minute is over, a conditional `UPDATE`
  lets exactly one worker send a trial request; success closes the circuit, failure opens it
  again. Healthy traffic does not write to the endpoint row (the reset `UPDATE` matches nothing).
- **Trade-offs**: in-memory state is free but each worker learns separately (4 workers, 4 times
  the failures) and forgets on restart; Redis would add a dependency for something Postgres
  already does. Counting the skipped attempt keeps retries bounded: putting it back uncounted
  would loop forever while an endpoint stays down for days. The cost is that a delivery whose
  attempts all land on an open circuit dies on the same schedule as before: the breaker saves
  capacity, it does not extend the retry window. A delivery whose attempt lands in the cooldown
  right after the receiver recovered loses that attempt, which can make its last one fail.

### 14. Token bucket rate limit in Postgres
- **Context**: every tenant shares the API, Postgres, the outbox, and the queues. One tenant with
  a client stuck in a loop can fill all of them and slow everyone else down.
- **Options**: fixed window counters; a token bucket. State in each API instance's memory, in
  Redis, or in Postgres.
- **Decision**: a token bucket per tenant (100 tokens, refilled at 50 per second) on
  `POST /events`, stored on `tenants`. One conditional `UPDATE` refills the bucket for the time
  elapsed, spends a token, and matches only if one is left; otherwise the API answers `429` with
  `Retry-After`. The limit is checked before the body is validated, so requests with an invalid
  body count too (malformed JSON is rejected earlier, by the JSON parser). Idempotent replays also
  spend a token.
- **Trade-offs**: a fixed window allows twice the limit around the window edge; a token bucket
  allows controlled bursts and caps the average. In-memory state is free but multiplies the limit
  by the number of API instances and resets on restart. Redis is the usual choice (fast, built
  for counters) but is a new dependency; decision 23 adds it as an option to compare. In Postgres, each
  request locks its tenant's row for a moment, so one tenant's requests queue behind each other
  without affecting other tenants, and every publish leaves a dead row version for autovacuum to
  clean up. The clock is each API instance's own; a clock behind the last
  refill gets no tokens back instead of negative ones.

### 15. Delivery queues sharded by tenant
- **Context**: with a single FIFO queue, a tenant with a million pending deliveries (a bulk
  import, within its rate limit) makes every other tenant's webhooks wait behind them, even
  though their endpoints are healthy. The circuit breaker does not help: nothing is failing.
- **Options**: one queue per tenant; a fixed number of shard queues; fair scheduling in Postgres.
- **Decision**: 8 shard queues, `deliveries.requested.0` to `.7`. The API picks the shard from a
  hash of the tenant id when it writes the outbox row (routing key `delivery.requested.N`). Each
  worker consumes every shard, and prefetch is per consumer, so each shard has its own slots and
  a full shard cannot use another shard's. Retries keep their shard: the worker parks a failed
  message through the tier's exchange with the shard's routing key, and the wait queue has no
  dead-letter routing key, so RabbitMQ sends it back with that same key. The pre-sharding key
  `delivery.requested` stays bound to shard 0, because RabbitMQ confirms and silently drops a
  message that matches no queue.
- **Trade-offs**: a queue per tenant isolates perfectly but makes the topology dynamic: queues
  created on signup and every worker subscribing to new ones at runtime. Shards keep a fixed
  topology, but isolation is probabilistic: tenants on the noisy tenant's shard (1 in 8) still
  wait behind it. A worker now holds up to 40 deliveries in flight (5 per shard) instead of 10.
  Changing the shard count moves tenants between shards, so in-flight ordering per tenant is not
  preserved across that change (ordering was never guaranteed: retries already reorder).
  Rolling it out needs order: the shard queues must exist before the API writes shard routing
  keys, or the publisher publishes messages that match no queue and RabbitMQ drops them. Start
  the new worker or publisher (which declare the topology) before the new API.

### 16. Kafka client: the official Confluent library
- **Context**: Phase 3 publishes delivery results to Kafka. The Node client has to be maintained
  and proven in production, because the guarantees (acks, ordering per partition, offsets) live
  inside it.
- **Options**: `kafkajs` (pure JS, the long-time favorite, no release since February 2023);
  `@platformatic/kafka` (pure JS, active, younger); `@confluentinc/kafka-javascript` (official,
  active, wraps librdkafka, the C client most non-Java Kafka clients use).
- **Decision**: `@confluentinc/kafka-javascript`, through its KafkaJS-style API. Kafka runs as a
  single `apache/kafka` node in KRaft mode (no ZooKeeper) with automatic topic creation turned
  off: the apps create their topics with an explicit partition count and fail fast when an
  existing topic has a different one, since adding partitions moves keys and breaks their order.
  Kafka confirms a new topic before every broker knows it, and this client has no
  `waitForLeaders`, so `ensureTopic` polls the topic's metadata until it shows up (up to 5 s).
- **Trade-offs**: it is a native addon. Prebuilt binaries cover macOS and Linux, but an unusual
  platform would compile librdkafka from source. Its install step downloads the binary with
  `node-pre-gyp`, which pulls in `tar`, flagged by `npm audit` at install time only.

### 17. Delivery results reach Kafka through a second outbox
- **Context**: every delivery attempt is stored in Postgres, and now it must also reach Kafka for
  analytics. Postgres and Kafka cannot commit together: publishing right after the commit loses
  the result if the worker crashes in between, and nobody would retry it.
- **Options**: publish to Kafka from the worker after the commit; a relay that reads
  `delivery_attempts` and remembers the last id it published; an outbox row written in the
  attempt's transaction.
- **Decision**: a `result_outbox` table, written in `recordAttempt`'s transaction, relayed by a
  second polling loop in the publisher with the same lock, send, wait, mark cycle as the RabbitMQ
  outbox. The message key is the tenant id, so one tenant's results share a partition, and the
  message carries the attempt's data (never the event payload or secrets), because stream
  consumers must not query our database. The producer waits for acks from every in-sync replica,
  is idempotent, and gives up on a batch after 30 s so a Kafka outage does not hold row locks for
  the 5-minute default.
- **Trade-offs**: the "last id" relay looks simpler but loses rows: identity ids are assigned at
  insert and become visible at commit, so a transaction that took id 10 and commits after the one
  that took id 11 lands behind the cursor and is never published. The outbox marks each row
  instead. Delivery is at-least-once: a crash between Kafka's ack and the commit re-sends the
  batch, so each message has a `resultId` (`deliveryId:attemptNumber`) for consumers to drop
  duplicates. A separate table, not the RabbitMQ outbox, so an outage of one broker never blocks
  the other's rows. Several relays keep their own batch in order but can interleave one tenant's
  results; consumers order by `attemptNumber` and `attemptedAt`, not by arrival.

### 18. Metrics consumer: commit the offset after the result is counted
- **Context**: the metrics consumer reads `delivery.results` and keeps hourly counters per
  endpoint. Kafka keeps messages after they are read; each consumer group stores its own offset
  (the next message to read) per partition, so where that commit happens decides what a crash
  costs.
- **Options**: auto-commit (offsets committed on a timer, processed or not); commit before
  processing (a crash loses the message); commit after processing (a crash re-reads it).
- **Decision**: auto-commit off, offset committed after the Postgres transaction that counts the
  result. Duplicates (re-reads after a crash, and relay re-sends, which arrive with a new offset)
  are dropped by claiming the `resultId` in `metrics_processed_results` with `ON CONFLICT DO
  NOTHING` in the same transaction as the counters: only the claimer counts, and a failed count
  releases the claim. A failed message is not committed and the client reads it again; an
  invalid one is logged and committed, so it cannot block its partition. Results are bucketed by
  `attemptedAt`, not arrival time, so order of arrival does not matter.
- **Trade-offs**: one Postgres transaction per message caps throughput; batching would be the
  next step. The claims table grows with every result; rows older than the topic's retention
  (7 days by default) can be pruned, since those messages can never be read again. Metrics live
  in the main Postgres for simplicity; at scale they would move to an analytics store. Several
  metrics processes share the partitions of the group, up to one process per partition (8).

### 19. Keyset pagination for the delivery history
- **Context**: `GET /events` lists a tenant's events while new ones keep arriving, and a tenant
  can have millions of them.
- **Options**: `LIMIT/OFFSET` with page numbers; a keyset cursor, "the page after this event".
- **Decision**: keyset. The cursor is the `(created_at, id)` of the last event on the page, sent
  back opaque (base64), and the next page is `WHERE (created_at, id) < cursor`, served by the
  `(tenant_id, created_at DESC)` index. The id breaks ties between events with the same
  timestamp. The cursor keeps `created_at` as Postgres text with microseconds: a JavaScript
  `Date` keeps milliseconds only, and events inside one millisecond would repeat or go missing.
  `GET /events/:id` reads the event, its deliveries, and their attempts in three queries inside one
  `REPEATABLE READ` snapshot, so an attempt recorded meanwhile cannot make a delivery's count
  disagree with its list. Another tenant's event answers 404, like an unknown one, so ids leak
  nothing. Reads are not rate limited: only `POST /events` spends the publishing budget.
- **Trade-offs**: `OFFSET` reads and discards every skipped row (page 200 costs 200 pages), and
  rows arriving between requests shift the pages, repeating or skipping events. Keyset costs the
  same at any depth and never shifts, but there is no "jump to page 37", only next.

### 20. Replay as a new delivery from Postgres
- **Context**: a `dead` delivery has to be sent again once the receiver is fixed, without losing
  its history or breaking the guarantees around it.
- **Options**: republish the message from the DLQ; reset the dead row to `pending`; insert a new
  delivery that points at the dead one.
- **Decision**: `POST /deliveries/:id/replay` inserts a new delivery with `replay_of` and its outbox
  message in one transaction, like `POST /events`. Only `dead` deliveries can be replayed (409
  otherwise, and for an inactive endpoint), once each: `UNIQUE (replay_of)` makes a second or
  racing request return the existing replay (200) instead of creating another, and a dead replay
  can be replayed in turn. The fan-out guard `UNIQUE (event_id, endpoint_id)` became a partial
  unique index on original deliveries only. The webhook keeps its `webhook-id` (the event id) and
  goes to the endpoint's current URL and secret.
- **Trade-offs**: the DLQ message carries only an id; the state lives in Postgres, so the replay
  starts there. Resetting the row looks simpler but breaks twice: restarting `attempt_count`
  collides with the original attempt numbers and with the metrics' `resultId`, and keeping it
  marks the replay dead after one failure. Keeping the `webhook-id` means a receiver that
  processed the original (it answered after our timeout) drops the replay as a duplicate, which
  is also why replaying a `succeeded` delivery is refused: a deduplicating receiver would ignore
  it. Not rate limited, since each dead delivery yields at most one replay. Bulk replay (every dead
  delivery of an endpoint) is left for later.

### 21. Dashboard signs in with the tenant's API key
- **Context**: the dashboard reads the history and replays deliveries through the same API, which
  only knows tenant API keys. Proper user accounts (sign-up, passwords, sessions) are a project of
  their own.
- **Options**: user accounts with a session cookie; the API key in `localStorage`; the API key in
  `sessionStorage`; the API key in memory only.
- **Decision**: the user pastes the API key and it stays in `sessionStorage`: it survives a reload,
  disappears when the tab closes, and is not shared with other tabs. A 401 clears it and asks
  again. The browser calls `/api` on the dashboard's own origin and the Vite dev server forwards
  it to the API (in production, the reverse proxy that serves the dashboard), so the API needs no
  CORS. TanStack Query handles caching, pagination (`useInfiniteQuery` over the cursor), and
  refetching the event after a replay; Tailwind CSS styles it. Containers fetch, presentational
  components only render props.
- **Trade-offs**: any script running on the page (an XSS) can read the key, and a key can publish
  events, not only read them. A production dashboard would sign users in with an `HttpOnly`
  session cookie and keep API keys on the server. Memory only would be safer but asks for the key
  on every reload.

### 22. Prometheus metrics on a private port, with few labels
- **Context**: logs explain what happened to one event, but not whether deliveries are failing
  more than usual or the outbox is falling behind. Without numbers over time, an outage shows up
  as a tenant's complaint. `endpoint_metrics_hourly` is product data per tenant, hourly; this is
  operational health per process, every few seconds.
- **Options**: push metrics to a collector (StatsD); expose them for Prometheus to scrape (pull);
  write the Prometheus text format by hand or use `prom-client`.
- **Decision**: each process serves `GET /metrics` with `prom-client` on its own port, separate
  from the API's public port, so tenants never see internals. The API records one histogram of
  request durations by method, route pattern, and status code (its `_count` is the request
  counter). The worker counts attempts by result (`succeeded`, `failed`, `circuit_open`),
  request durations, and deliveries that went dead. The publisher reads the backlog of both
  outboxes from Postgres on every scrape: pending rows and the age of the oldest one. Every
  process adds the standard Node metrics (CPU, memory, event loop lag).
- **Trade-offs**: labels stay low-cardinality; each label combination is its own time series, so
  `tenantId` or a raw path with ids would create one series per tenant or per id. The route label
  is the pattern (`/events/:id`), and unknown paths share `unmatched`. Per-tenant numbers stay in
  Postgres. If Postgres cannot be read, the backlog series disappear from that scrape instead of
  showing a stale value, and the page is still served, so the publisher does not look down.
  Counting the backlog costs two small queries per scrape through the partial pending indexes.
  The publisher reports its own backlog, so a stopped publisher shows as `up == 0` rather than as
  a growing age; the age catches a publisher that runs but cannot publish. Rates come from the
  increase between scrapes, so a series that first appears at 20 loses those 20: the worker
  starts its known series at 0, but the first request of a new route and status combination in
  the API is missed. Queue depths come from RabbitMQ's own Prometheus plugin, not from our code.
  Prometheus (scraping every 5 s) and Grafana run in Compose; the dashboard is provisioned from
  `infra/grafana`, so edits in the UI are not saved: change the JSON instead.

### 23. Rate limit in Redis as an option, failing open
- **Context**: the Postgres bucket (decision 14) adds an `UPDATE` to every publish, and one
  tenant's requests wait for each other on its row lock. Redis is the usual store for rate limit
  counters; the roadmap asked to compare both.
- **Options**: replace the Postgres bucket; keep both behind one interface. In Redis: a few
  commands in a `MULTI` transaction; a Lua script. When Redis is unreachable: fail closed (`500`,
  nobody publishes) or fail open (no limit while it is down).
- **Decision**: both stores implement the same token bucket, and `RATE_LIMITER=postgres|redis`
  picks one (Postgres by default). In Redis a Lua script reads, refills, spends, and writes the
  bucket, and sets a 60 s expiry so idle tenants' buckets disappear. The same test suite runs
  against both. The API fails open: when Redis cannot be reached, the request goes through and
  a warning is logged. The client does not queue commands while disconnected and reconnects in
  the background, so the API also starts without Redis.
- **Trade-offs**: Redis runs one script at a time, so the script cannot be interleaved, the same
  guarantee as the row lock, with no write to Postgres. It is one more service to run, and its
  buckets are not durable, which is harmless: a lost bucket counts as a full one, at worst a
  burst of 100 extra requests. Failing open protects publishing from a limiter outage but leaves
  tenants unlimited while Redis is down; the crash-only processes (decision 9) die instead,
  because they lose no work by dying, while failing closed here would stop every tenant. A Redis
  that accepts connections but never answers would still hold requests: there is no command
  timeout yet. `MULTI` was not enough because the refill needs to read the bucket before
  deciding, and a read inside `MULTI` only returns when the transaction runs.

### 24. Chaos tests and a stale delivery sweep
- **Context**: every guarantee so far had its own test, but none checked the whole system while
  its processes die. A manual experiment had already left one delivery `pending` forever: the
  broker lost its message after the publisher had marked the outbox row as published, and nothing
  ever looked at that delivery again.
- **Options**: for the tests, a Vitest suite or a separate runner. For the gap, quorum queues
  (RabbitMQ replicates each message to several nodes) or a sweep in Postgres that republishes
  deliveries with no progress for too long.
- **Decision**: a separate runner, `npm run chaos`, outside `npm test` because it takes minutes
  and kills the shared broker. It checks one invariant: every accepted event ends delivered (or
  dead), duplicates allowed. Before the fix, `message-loss` failed with every lost message left as
  a stuck delivery; `workers`, `publisher` and `broker` passed. The fix is a third loop in the
  publisher: a delivery that is `pending` (with no unpublished outbox row), or `retrying` for
  longer than its retry tier's delay plus jitter, plus a grace period (`STALE_DELIVERY_GRACE_MS`,
  10 minutes by default), gets a new outbox row and its `updated_at` touched. Each one is logged
  as a warning and counted in `stale_deliveries_requeued_total`. With it, all four scenarios pass.
- **Trade-offs**: the sweep repairs a loss from any cause (broker, a bug, an operator purging a
  queue), which quorum queues would not, and it adds no infrastructure; it needs a few-node
  cluster to protect anything anyway. It relies on idempotent workers: when a message was only
  slow, not lost, the second copy finds the delivery finished and is skipped; if both copies of a
  retrying delivery arrive while it is still failing, each counts as an attempt. A queue backlog
  longer than the grace period therefore gets one extra message per waiting delivery per grace
  period, so the grace must stay above normal backlogs. A lost message is found only after its
  longest legitimate wait, up to 2.4 hours for the last retry tier. A partial index on unfinished
  deliveries keeps the sweep cheap as the table grows.
