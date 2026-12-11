// SQL for the events feature. The writes run inside one transaction (see create-event.ts); the
// reads at the end serve the delivery history.
import type pg from "pg";
import { shardRoutingKey, tenantShard } from "@event-dispatcher/shared/messages";
import { withTransaction, type Db } from "@event-dispatcher/shared/db/transaction";
import type { EventCursor } from "./cursor.ts";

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

export interface EventSummary {
  id: string;
  type: string;
  createdAt: Date;
  cursor: EventCursor;
}

// One page of the tenant's events, newest first, starting after `after` (keyset pagination; see
// cursor.ts). The (tenant_id, created_at DESC) index jumps straight to the cursor, so a deep page
// costs the same as the first one. The id breaks ties between events with the same created_at.
export async function listEvents(
  db: Db,
  input: { tenantId: string; limit: number; after: EventCursor | null },
): Promise<EventSummary[]> {
  const result = await db.query<{ id: string; type: string; created_at: Date; cursor_created_at: string }>(
    `SELECT id, type, created_at,
            to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS cursor_created_at
     FROM events
     WHERE tenant_id = $1
       AND ($2::timestamptz IS NULL OR (created_at, id) < ($2::timestamptz, $3::uuid))
     ORDER BY created_at DESC, id DESC
     LIMIT $4`,
    [input.tenantId, input.after?.createdAt ?? null, input.after?.id ?? null, input.limit],
  );
  return result.rows.map((row) => ({
    id: row.id,
    type: row.type,
    createdAt: row.created_at,
    cursor: { createdAt: row.cursor_created_at, id: row.id },
  }));
}

export interface DeliveryAttempt {
  attemptNumber: number;
  statusCode: number | null;
  durationMs: number;
  error: string | null;
  attemptedAt: Date;
}

export interface EventHistory {
  id: string;
  type: string;
  payload: Record<string, unknown>;
  createdAt: Date;
  deliveries: {
    id: string;
    endpointId: string;
    url: string;
    replayOf: string | null;
    status: string;
    attemptCount: number;
    lastAttemptAt: Date | null;
    attempts: DeliveryAttempt[];
  }[];
}

// An event with every delivery and every attempt, or null when the tenant has no such event (another
// tenant's event included). Three queries, whatever the number of deliveries, inside one
// REPEATABLE READ snapshot: a worker recording an attempt between them cannot make a delivery's
// attempt_count disagree with its list of attempts.
export async function findEventHistory(pool: pg.Pool, tenantId: string, eventId: string): Promise<EventHistory | null> {
  return withTransaction(pool, async (client) => {
    await client.query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY");

    const event = await client.query<{ id: string; type: string; payload: Record<string, unknown>; created_at: Date }>(
      "SELECT id, type, payload, created_at FROM events WHERE id = $1 AND tenant_id = $2",
      [eventId, tenantId],
    );
    const eventRow = event.rows[0];
    if (!eventRow) return null;

    const deliveries = await client.query<{
      id: string;
      endpoint_id: string;
      url: string;
      replay_of: string | null;
      status: string;
      attempt_count: number;
      last_attempt_at: Date | null;
    }>(
      `SELECT d.id, d.endpoint_id, en.url, d.replay_of, d.status, d.attempt_count, d.last_attempt_at
       FROM deliveries d JOIN endpoints en ON en.id = d.endpoint_id
       WHERE d.event_id = $1
       ORDER BY d.created_at, d.id`,
      [eventId],
    );

    const attempts = await client.query<{
      delivery_id: string;
      attempt_number: number;
      status_code: number | null;
      duration_ms: number;
      error: string | null;
      attempted_at: Date;
    }>(
      `SELECT a.delivery_id, a.attempt_number, a.status_code, a.duration_ms, a.error, a.attempted_at
       FROM delivery_attempts a JOIN deliveries d ON d.id = a.delivery_id
       WHERE d.event_id = $1
       ORDER BY a.delivery_id, a.attempt_number`,
      [eventId],
    );
    const attemptsByDelivery = new Map<string, DeliveryAttempt[]>();
    for (const row of attempts.rows) {
      const list = attemptsByDelivery.get(row.delivery_id) ?? [];
      list.push({
        attemptNumber: row.attempt_number,
        statusCode: row.status_code,
        durationMs: row.duration_ms,
        error: row.error,
        attemptedAt: row.attempted_at,
      });
      attemptsByDelivery.set(row.delivery_id, list);
    }

    return {
      id: eventRow.id,
      type: eventRow.type,
      payload: eventRow.payload,
      createdAt: eventRow.created_at,
      deliveries: deliveries.rows.map((row) => ({
        id: row.id,
        endpointId: row.endpoint_id,
        url: row.url,
        replayOf: row.replay_of,
        status: row.status,
        attemptCount: row.attempt_count,
        lastAttemptAt: row.last_attempt_at,
        attempts: attemptsByDelivery.get(row.id) ?? [],
      })),
    };
  });
}
