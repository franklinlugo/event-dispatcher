// SQL for the delivery worker.
import type pg from "pg";
import { withTransaction, type Db } from "@event-dispatcher/shared/db/transaction";
import type { AttemptResult } from "./send-webhook.ts";

export interface DeliveryToSend {
  status: "pending" | "retrying" | "succeeded" | "dead";
  url: string;
  secret: string; // endpoint signing secret; never logged, never sent through the broker
  eventId: string;
  tenantId: string;
  type: string;
  payload: unknown;
  createdAt: Date;
}

// Everything needed to send one delivery, read fresh from Postgres (the message only has the id).
export async function loadDelivery(db: Db, deliveryId: string): Promise<DeliveryToSend | null> {
  const result = await db.query<{
    status: DeliveryToSend["status"];
    url: string;
    secret: string;
    event_id: string;
    tenant_id: string;
    type: string;
    payload: unknown;
    created_at: Date;
  }>(
    `SELECT d.status, en.url, en.secret, ev.id AS event_id, ev.tenant_id, ev.type, ev.payload, ev.created_at
     FROM deliveries d
     JOIN events ev ON ev.id = d.event_id
     JOIN endpoints en ON en.id = d.endpoint_id
     WHERE d.id = $1`,
    [deliveryId],
  );
  const row = result.rows[0];
  if (!row) return null;
  return {
    status: row.status,
    url: row.url,
    secret: row.secret,
    eventId: row.event_id,
    tenantId: row.tenant_id,
    type: row.type,
    payload: row.payload,
    createdAt: row.created_at,
  };
}

export type DeliveryStatus = DeliveryToSend["status"];

// Stores one attempt and the delivery's new state together. Returns the attempt number and the
// new status: succeeded, retrying, or dead when this failed attempt was the last one allowed.
// The counter is incremented in the UPDATE itself, so two workers handling duplicate messages
// at the same time get different numbers instead of colliding. A delivery that already
// succeeded is never moved back to "retrying" by a late failing duplicate.
export async function recordAttempt(
  pool: pg.Pool,
  deliveryId: string,
  attempt: AttemptResult,
  maxAttempts: number,
): Promise<{ attemptNumber: number; status: DeliveryStatus }> {
  return withTransaction(pool, async (client) => {
    const updated = await client.query<{ attempt_count: number; status: DeliveryStatus }>(
      `UPDATE deliveries
       SET attempt_count = attempt_count + 1,
           status = CASE
             WHEN status = 'succeeded' THEN status
             WHEN $2 THEN 'succeeded'
             WHEN attempt_count + 1 >= $3 THEN 'dead'
             ELSE 'retrying'
           END,
           last_attempt_at = now(),
           updated_at = now()
       WHERE id = $1
       RETURNING attempt_count, status`,
      [deliveryId, attempt.succeeded, maxAttempts],
    );
    const row = updated.rows[0];
    if (!row) throw new Error(`delivery ${deliveryId} disappeared while being delivered`);
    await client.query(
      `INSERT INTO delivery_attempts (delivery_id, attempt_number, status_code, duration_ms, error)
       VALUES ($1, $2, $3, $4, $5)`,
      [deliveryId, row.attempt_count, attempt.statusCode, attempt.durationMs, attempt.error],
    );
    return { attemptNumber: row.attempt_count, status: row.status };
  });
}
