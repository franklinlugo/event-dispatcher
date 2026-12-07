// SQL for the delivery worker.
import type pg from "pg";
import { withTransaction, type Db } from "@event-dispatcher/shared/db/transaction";
import type { AttemptResult } from "./send-webhook.ts";

export interface DeliveryToSend {
  status: "pending" | "retrying" | "succeeded" | "dead";
  url: string;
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
    event_id: string;
    tenant_id: string;
    type: string;
    payload: unknown;
    created_at: Date;
  }>(
    `SELECT d.status, en.url, ev.id AS event_id, ev.tenant_id, ev.type, ev.payload, ev.created_at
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
    eventId: row.event_id,
    tenantId: row.tenant_id,
    type: row.type,
    payload: row.payload,
    createdAt: row.created_at,
  };
}

// Stores one attempt and the delivery's new state together. Returns the attempt number.
// The counter is incremented in the UPDATE itself, so two workers handling duplicate messages
// at the same time get different numbers instead of colliding. A delivery that already
// succeeded is never moved back to "retrying" by a late failing duplicate.
export async function recordAttempt(pool: pg.Pool, deliveryId: string, attempt: AttemptResult): Promise<number> {
  return withTransaction(pool, async (client) => {
    const updated = await client.query<{ attempt_count: number }>(
      `UPDATE deliveries
       SET attempt_count = attempt_count + 1,
           status = CASE WHEN status = 'succeeded' THEN status ELSE $2 END,
           last_attempt_at = now(),
           updated_at = now()
       WHERE id = $1
       RETURNING attempt_count`,
      [deliveryId, attempt.succeeded ? "succeeded" : "retrying"],
    );
    const attemptNumber = updated.rows[0]?.attempt_count;
    if (attemptNumber === undefined) throw new Error(`delivery ${deliveryId} disappeared while being delivered`);
    await client.query(
      `INSERT INTO delivery_attempts (delivery_id, attempt_number, status_code, duration_ms, error)
       VALUES ($1, $2, $3, $4, $5)`,
      [deliveryId, attemptNumber, attempt.statusCode, attempt.durationMs, attempt.error],
    );
    return attemptNumber;
  });
}
