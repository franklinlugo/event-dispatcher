// SQL for the events feature. These run inside one transaction (see create-event.ts).
import { DELIVERY_REQUESTED } from "@event-dispatcher/shared/messages";
import type { Db } from "@event-dispatcher/shared/db/transaction";

export async function insertEvent(
  db: Db,
  input: { tenantId: string; type: string; payload: Record<string, unknown> },
): Promise<{ id: string; createdAt: Date }> {
  const result = await db.query<{ id: string; created_at: Date }>(
    "INSERT INTO events (tenant_id, type, payload) VALUES ($1, $2, $3) RETURNING id, created_at",
    [input.tenantId, input.type, input.payload],
  );
  const row = result.rows[0];
  if (!row) throw new Error("INSERT ... RETURNING returned no row");
  return { id: row.id, createdAt: row.created_at };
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

// One outbox message per delivery. The message carries only the delivery id (thin message).
export async function insertOutboxMessages(db: Db, deliveryIds: string[]): Promise<void> {
  if (deliveryIds.length === 0) return;
  await db.query(
    `INSERT INTO outbox (routing_key, payload)
     SELECT $1, jsonb_build_object('deliveryId', delivery_id)
     FROM unnest($2::uuid[]) AS delivery_id`,
    [DELIVERY_REQUESTED, deliveryIds],
  );
}
