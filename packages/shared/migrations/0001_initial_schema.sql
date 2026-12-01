-- 0001_initial_schema.sql
-- Phase 1 schema: tenants, endpoints, events, deliveries, delivery_attempts, outbox.
-- Public entities use UUIDs (safe to expose, can be generated anywhere).
-- Append-only internal tables use bigint identity (small, naturally ordered).
-- No ON DELETE CASCADE: delivery history is never deleted as a side effect.

CREATE TABLE tenants (
  id            uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  name          text NOT NULL,
  -- Only a hash of the API key is stored; the plain key is shown once at creation.
  api_key_hash  text NOT NULL UNIQUE,
  created_at    timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE endpoints (
  id           uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id    uuid NOT NULL REFERENCES tenants (id),
  url          text NOT NULL,
  -- Signing secret for HMAC. Stored retrievable (not hashed) because the worker
  -- needs it to sign every request. Encryption at rest is a later improvement.
  secret       text NOT NULL,
  event_types  text[] NOT NULL CHECK (cardinality(event_types) > 0),
  -- Endpoints are disabled, never deleted, so past deliveries keep their reference.
  is_active    boolean NOT NULL DEFAULT true,
  created_at   timestamptz NOT NULL DEFAULT now(),
  updated_at   timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX endpoints_tenant_id_idx ON endpoints (tenant_id);

CREATE TABLE events (
  id          uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id   uuid NOT NULL REFERENCES tenants (id),
  type        text NOT NULL,
  payload     jsonb NOT NULL,
  created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX events_tenant_id_created_at_idx ON events (tenant_id, created_at DESC);

-- One row per (event, endpoint): the current state of delivering that event to that endpoint.
CREATE TABLE deliveries (
  id               uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  event_id         uuid NOT NULL REFERENCES events (id),
  endpoint_id      uuid NOT NULL REFERENCES endpoints (id),
  status           text NOT NULL DEFAULT 'pending'
                   CHECK (status IN ('pending', 'retrying', 'succeeded', 'dead')),
  attempt_count    integer NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
  last_attempt_at  timestamptz,
  created_at       timestamptz NOT NULL DEFAULT now(),
  updated_at       timestamptz NOT NULL DEFAULT now(),
  -- Guards against fanning out the same event to the same endpoint twice.
  UNIQUE (event_id, endpoint_id)
);

CREATE INDEX deliveries_endpoint_id_idx ON deliveries (endpoint_id);

-- One row per HTTP attempt. Append-only history.
CREATE TABLE delivery_attempts (
  id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  delivery_id     uuid NOT NULL REFERENCES deliveries (id),
  attempt_number  integer NOT NULL CHECK (attempt_number > 0),
  status_code     integer,          -- NULL when there was no HTTP response (timeout, DNS, refused)
  duration_ms     integer NOT NULL CHECK (duration_ms >= 0),
  error           text,
  attempted_at    timestamptz NOT NULL DEFAULT now(),
  -- A redelivered message cannot record the same attempt twice.
  UNIQUE (delivery_id, attempt_number)
);

-- Messages waiting to be published to RabbitMQ. Written in the same transaction
-- as the business rows; the publisher sets published_at after the broker confirms.
CREATE TABLE outbox (
  id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  routing_key   text NOT NULL,
  payload       jsonb NOT NULL,
  created_at    timestamptz NOT NULL DEFAULT now(),
  published_at  timestamptz
);

-- Partial index: the publisher only scans pending rows, which are usually few.
CREATE INDEX outbox_pending_idx ON outbox (id) WHERE published_at IS NULL;
