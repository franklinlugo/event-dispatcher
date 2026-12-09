-- 0002_event_idempotency_keys.sql
-- Optional client-chosen key that makes POST /events safe to retry. A key is scoped to its
-- tenant and never expires: once used, it always maps to the same event.
ALTER TABLE events ADD COLUMN idempotency_key text;

-- The arbiter for concurrent requests with the same key: only one INSERT can win. Partial, so
-- events created without a key are not constrained.
CREATE UNIQUE INDEX events_tenant_id_idempotency_key_idx
  ON events (tenant_id, idempotency_key)
  WHERE idempotency_key IS NOT NULL;
