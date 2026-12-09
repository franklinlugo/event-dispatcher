// SQL for the events feature. These run inside one transaction (see create-event.ts).
import { shardRoutingKey, tenantShard } from "@event-dispatcher/shared/messages";
import type { Db } from "@event-dispatcher/shared/db/transaction";

// Returns null when the tenant already used this idempotency key. If another transaction is
// inserting the same key right now, Postgres makes this INSERT wait for it to commit or roll back,
// so two concurrent requests can never both create an event.
export async function insertEvent(
  db: Db,
  input: { tenantId: string; type: string; payload: Record<string, unknown>; idempotencyKey: string | null },
): Promise<{ id: string; createdAt: Date } | null> {
  const result = await db.query<{ id: string; created_at: Date }>(
    `INSERT INTO events (tenant_id, type, payload, idempotency_key) VALUES ($1, $2, $3, $4)
     ON CONFLICT (tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
     RETURNING id, created_at`,
    [input.tenantId, input.type, input.payload, input.idempotencyKey],
  );
  const row = result.rows[0];
  return row ? { id: row.id, createdAt: row.created_at } : null;
}

// The event a tenant already created with this key. `sameRequest` compares type and payload as
// jsonb, so the order of keys in the payload does not matter.
export async function findEventByIdempotencyKey(
  db: Db,
  input: { tenantId: string; idempotencyKey: string; type: string; payload: Record<string, unknown> },
): Promise<{ id: string; type: string; createdAt: Date; deliveries: number; sameRequest: boolean } | null> {
  const result = await db.query<{ id: string; type: string; created_at: Date; deliveries: number; same_request: boolean }>(
    `SELECT e.id, e.type, e.created_at,
            (SELECT count(*)::int FROM deliveries d WHERE d.event_id = e.id) AS deliveries,
            (e.type = $3 AND e.payload = $4::jsonb) AS same_request
     FROM events e
     WHERE e.tenant_id = $1 AND e.idempotency_key = $2`,
    [input.tenantId, input.idempotencyKey, input.type, input.payload],
  );
  const row = result.rows[0];
  if (!row) return null;
  return { id: row.id, type: row.type, createdAt: row.created_at, deliveries: row.deliveries, sameRequest: row.same_request };
}

// Fan-out: one delivery per active endpoint of this tenant subscribed to the event type,
// in a single statement. Subscribers are fixed at the moment the event is accepted.
export async function insertDeliveries(
  db: Db,
  input: { tenantId: string; eventId: string; type: string },
): Promise<string[]> {
  const result = await db.query<{ id: string }>(
    `INSERT INTO deliveries (event_id, endpoint_id)
     SELECT $1, id
     FROM endpoints
     WHERE tenant_id = $2 AND is_active AND $3 = ANY (event_types)
     RETURNING id`,
    [input.eventId, input.tenantId, input.type],
  );
  return result.rows.map((row) => row.id);
}

// One outbox message per delivery. The message carries only the delivery id (thin message) and is
// routed to the tenant's shard queue.
export async function insertOutboxMessages(db: Db, tenantId: string, deliveryIds: string[]): Promise<void> {
  if (deliveryIds.length === 0) return;
  await db.query(
    `INSERT INTO outbox (routing_key, payload)
     SELECT $1, jsonb_build_object('deliveryId', delivery_id)
     FROM unnest($2::uuid[]) AS delivery_id`,
    [shardRoutingKey(tenantShard(tenantId)), deliveryIds],
  );
}
