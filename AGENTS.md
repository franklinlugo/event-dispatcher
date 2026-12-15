# AGENTS.md

Instructions for AI agents working in this repository. Read before every session.

## Project overview

**event-dispatcher** is a reliable webhook delivery platform (a small Svix/Hookdeck).
Tenants register endpoints and publish events through an HTTP API. The system delivers each
event to every subscribed endpoint over signed HTTP POST, retries failures with exponential
backoff + jitter, sends exhausted deliveries to a dead letter queue, and records every attempt.

Flow: `POST /events` → Postgres (`events` + `outbox`, same transaction) → outbox publisher →
RabbitMQ → delivery worker → HTTP POST → retry (TTL queues + DLX) → DLQ after max attempts.
Each attempt also writes a `result_outbox` row; the publisher relays it to Kafka (`delivery.results`),
and the metrics consumer aggregates it into hourly metrics.

The project has two equal goals: **learning** (queues, reliability, distributed systems) and
**portfolio** (README, diagrams, tests, live demo). Work in the current phase only; see the
roadmap in `README.md`.

## Stack

- Node.js >= 22.18 (runs `.ts` files natively via type stripping; no build step in dev), TypeScript (strict, ESM), npm workspaces
- Express 5 (API), zod for request validation
- PostgreSQL via `pg`, plain SQL migrations (no ORM)
- RabbitMQ via `amqplib`
- Vitest
- Docker Compose for local infrastructure
- Kafka (KRaft, single node in dev) via `@confluentinc/kafka-javascript`
- Redis via `redis`, only for rate limit buckets when the API runs with `RATE_LIMITER=redis` (Postgres is the default)
- Dashboard: React, Vite, TanStack Query, Tailwind CSS (`apps/dashboard`, browser code)
- Metrics: Prometheus text format via `prom-client`; each process serves `GET /metrics` on its own port (`@event-dispatcher/shared/metrics`)
- Monitoring: Prometheus and Grafana in Compose, configured in `infra/` (dashboard JSON provisioned from `infra/grafana/dashboards`)

## Folder layout

```
apps/api/         HTTP API: endpoints, events, outbox write
apps/publisher/   Outbox publisher: polls the outbox table and publishes to RabbitMQ
apps/worker/      Delivery worker: consumes RabbitMQ, sends HTTP POST, records attempts, retries
apps/metrics/     Metrics consumer: reads delivery results from Kafka into hourly metrics
apps/dashboard/   Web dashboard (React): delivery history per event and replay of dead deliveries
packages/shared/  Shared types, config loading, logging, DB/broker helpers
tools/chaos/      Chaos runner: kills processes and the broker under load, checks no event is lost
docs/             Architecture notes and design decisions
infra/            Infra config files (e.g. Prometheus, Grafana) as they are added
compose.yaml      Local infrastructure (Postgres, RabbitMQ, Kafka, Redis, Prometheus, Grafana); `docker compose` finds it from the root
```

Each app is a separate process that scales independently (few publishers, many workers).
Apps may import from `packages/shared`; apps never import from each other.

## Commands

Run from the repo root.

| Task | Command | Status |
|------|---------|--------|
| Install | `npm install` | ready |
| Start infra | `cp .env.example .env && npm run infra:up` | ready |
| Stop infra | `npm run infra:down` | ready |
| DB shell | `docker compose exec postgres psql -U dispatcher -d event_dispatcher` | ready |
| Typecheck | `npm run typecheck` | ready |
| Test | `npm test` | ready (needs `npm run infra:up` and `REDIS_URL`, since the rate limit tests run against Postgres and Redis; uses the `<db>_test` database, reset on every run; Vitest projects `backend` and `dashboard`, run one with `npx vitest run --project dashboard`) |
| Dev (API) | `npm run dev:api` | ready (restarts on file changes; port `API_PORT`, default 3000; rate limit buckets in Postgres, or Redis with `RATE_LIMITER=redis`; metrics on `API_METRICS_PORT`, default 9101) |
| Dev (publisher) | `npm run dev:publisher` | ready (polls the outbox every second and publishes to RabbitMQ, exiting if that connection drops; a second loop relays `result_outbox` to the Kafka topic `delivery.results`; a third republishes stale deliveries (no progress past their longest wait plus `STALE_DELIVERY_GRACE_MS`, default 10 min); metrics on `PUBLISHER_METRICS_PORT`, default 9102) |
| Dev (worker) | `npm run dev:worker` | ready (consumes the 8 shard queues `deliveries.requested.0`-`.7`, POSTs each delivery, records the attempt, then acks; failures wait in `deliveries.wait.N` and return to their shard, up to 6 attempts over ~2.5 h, then go to `deliveries.dead`; after 5 failures in a row an endpoint's circuit opens and its attempts fail without HTTP for 1 min; metrics on `WORKER_METRICS_PORT`, default 9103) |
| Dev (dashboard) | `npm run dev:dashboard` | ready (Vite on :5173; `/api` is proxied to the API on `API_PORT`; paste a tenant API key to sign in) |
| Dev (metrics) | `npm run dev:metrics` | ready (consumer group `metrics` on `delivery.results`; counts each result once into `endpoint_metrics_hourly`, then commits its offset) |
| Chaos tests | `npm run chaos [-- <scenario>...]` | ready (needs `npm run infra:up`; own `<db>_chaos` database and `chaos` vhost; scenarios `workers`, `publisher`, `broker`, `message-loss`; kills the RabbitMQ container; not part of `npm test`) |
| Create tenant | `npm run tenant:create -- "Name"` | ready (prints the API key once) |
| Migrate | `npm run migrate` | ready (needs Postgres up; applies `packages/shared/migrations/*.sql`) |
| Lint | `npm run lint` | not yet defined (tool pending decision) |

Update this table when a command is added or changes.

## Code conventions

- **TypeScript strict** (see `tsconfig.base.json`). No `any`; use `unknown` and narrow. No non-null `!` unless justified in a comment.
- **ESM** with explicit `.ts` extensions in relative imports, so Node can run the sources directly (`tsc` rewrites them to `.js` on build). Only erasable TypeScript syntax: no `enum`, `namespace` values, or parameter properties.
- **Cross-package imports** go through the `exports` map in `packages/shared/package.json` (`@event-dispatcher/shared/logger`); add an entry when exposing a new module.
- **API code layout**: one folder per feature (`endpoints/`, `events/`) with `routes.ts` (HTTP + validation) and `queries.ts` (plain SQL functions that take the connection as a parameter, so callers can share one transaction). Every tenant-owned query filters by `tenant_id`. Writes that must succeed or fail together run inside `withTransaction` (`@event-dispatcher/shared/db/transaction`); never pass the pool to a query that belongs to an open transaction.
- **Message contract**: broker messages are defined in `@event-dispatcher/shared/messages` and carry only ids (thin messages). Consumers load the rest from Postgres; secrets never go through the broker.
- **Naming**: files `kebab-case.ts`; types/classes `PascalCase`; functions/variables `camelCase`; constants `UPPER_SNAKE_CASE`; SQL tables/columns `snake_case`, tables plural.
- **SQL**: parameterized queries only (`$1, $2`), never string interpolation. Migrations are numbered, forward-only `.sql` files in `packages/shared/migrations/` (`0002_short_name.sql`). Never edit an applied migration; add a new one.
- **Typecheck scripts**: a workspace gets a `typecheck` script once it has `.ts` files (an empty `src` makes `tsc` fail).
- **Error handling**: validate input at the edges (HTTP, queue messages). Throw typed errors; never swallow errors silently. Every failed delivery attempt is retryable: network errors, timeouts, and any non-2xx response, 4xx included (a receiver's 404 or 401 is often a deploy or config change in progress). Only our own invalid input is permanent: an invalid queue message goes straight to the DLQ. Workers ack only after the outcome is persisted.
- **Metrics**: register metrics on the registry the entry file creates and passes in, never on prom-client's global one. Labels only take a few fixed values (`result`, `route` pattern, `table`); never ids such as `tenantId` or a raw path. Start series with known label values at 0, so the first increase reaches `rate()`.
- **Logging**: structured JSON to stdout, one object per line, with a `level`, `msg`, and context ids (`tenantId`, `eventId`, `deliveryId`). Never log secrets, signing keys, or full payloads.
- **Config**: read environment variables only through the helpers in `@event-dispatcher/shared/config`; each app builds its config once at startup in its entry file. Fail fast on missing or malformed config.
- Prefer simple, readable code over clever abstractions.

## Testing rules

- Vitest. Test files live next to the code: `*.test.ts` (`*.test.tsx` in the dashboard). The dashboard runs in its own Vitest project with jsdom; its tests render the whole app with an injected fake `fetch`.
- Reliability behaviors MUST have tests, not only happy paths: outbox (event and outbox row commit or roll back together), retries and backoff schedule, DLQ after max attempts, idempotency, signature verification.
- Integration tests run against the real Postgres/RabbitMQ/Kafka from `compose.yaml`, not mocks, when the behavior depends on them.
- The test database is `TEST_DATABASE_URL`, or `DATABASE_URL` with `_test` appended. The Vitest global setup creates it, wipes the `public` schema, and applies migrations. It refuses names that do not end in `_test`.
- Test files run one at a time (`fileParallelism: false`) because they share the database. Reset tables with `TRUNCATE` in `beforeEach`; do not rely on rolled-back transactions, since outbox behavior depends on real commits.
- Tests are deterministic: inject clocks and random sources (jitter) instead of relying on real time.
- Write the failing test first when the expected behavior is clear.

## Teaching mode (how to work with the owner)

The owner is a senior engineer new to message queues and event-driven systems.

- Before implementing a non-trivial piece, explain the concept and the trade-off in a few sentences, then implement it.
- Name the failure scenario each pattern protects against (e.g., "crash between DB commit and publish loses the event").
- Work in small steps. Stop and wait for confirmation before moving to the next step. Never build several phases at once.
- If you see a better approach than the one requested, say so before implementing either.
- Chat with the owner in Spanish. Write all code, docs, and commit messages in English.

## Do not

- Do not use an ORM or query builder. Plain SQL with `pg`.
- Do not add dependencies (runtime or dev) without asking first and explaining why.
- Do not add abstractions or layers that were not requested.
- Do not commit secrets or `.env` files. Only `.env.example` is tracked.
- Do not skip, delete, or weaken tests to make them pass.
- Do not work ahead of the current phase.
