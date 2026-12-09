// SQL for the delivery worker.
import type pg from "pg";
import { withTransaction, type Db } from "@event-dispatcher/shared/db/transaction";
import type { AttemptResult } from "./send-webhook.ts";

export interface DeliveryToSend {
  status: "pending" | "retrying" | "succeeded" | "dead";
  endpointId: string;
  circuitOpenUntil: Date | null;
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
    endpoint_id: string;
    circuit_open_until: Date | null;
    url: string;
    secret: string;
    event_id: string;
    tenant_id: string;
    type: string;
    payload: unknown;
    created_at: Date;
  }>(
    `SELECT d.status, en.id AS endpoint_id, en.circuit_open_until, en.url, en.secret, ev.id AS event_id, ev.tenant_id, ev.type, ev.payload, ev.created_at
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
    endpointId: row.endpoint_id,
    circuitOpenUntil: row.circuit_open_until,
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
//
// `circuit` updates the endpoint's breaker in the same transaction. It is null for an attempt
// that never called the endpoint (circuit open), which says nothing about the endpoint's health.
export async function recordAttempt(
  pool: pg.Pool,
  deliveryId: string,
  attempt: AttemptResult,
  maxAttempts: number,
  circuit: { endpointId: string; failureThreshold: number; reopensAt: Date } | null,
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
    if (circuit) await updateCircuit(client, circuit, attempt.succeeded);
    return { attemptNumber: row.attempt_count, status: row.status };
  });
}

// A success closes the circuit. The WHERE skips the write when it is already closed with no
// failures, the common case, so healthy traffic does not lock the endpoint row on every attempt.
// A failure counts, and opens (or re-opens) the circuit once the count reaches the threshold.
// GREATEST: a slow request that started before the circuit opened can fail after it; its earlier
// reopen time must never pull the open window back. GREATEST ignores NULL (closed circuit).
async function updateCircuit(
  db: Db,
  circuit: { endpointId: string; failureThreshold: number; reopensAt: Date },
  succeeded: boolean,
): Promise<void> {
  if (succeeded) {
    await db.query(
      `UPDATE endpoints SET consecutive_failures = 0, circuit_open_until = NULL
       WHERE id = $1 AND (consecutive_failures > 0 OR circuit_open_until IS NOT NULL)`,
      [circuit.endpointId],
    );
    return;
  }
  await db.query(
    `UPDATE endpoints
     SET consecutive_failures = consecutive_failures + 1,
         circuit_open_until = CASE
           WHEN consecutive_failures + 1 >= $2 THEN GREATEST(circuit_open_until, $3)
           ELSE circuit_open_until
         END
     WHERE id = $1`,
    [circuit.endpointId, circuit.failureThreshold, circuit.reopensAt],
  );
}

// Claims the half-open trial. Only one UPDATE can match while the cooldown is over, because the
// winner moves circuit_open_until into the future; concurrent claimers then match no row.
export async function claimCircuitTrial(db: Db, endpointId: string, now: Date, reopensAt: Date): Promise<boolean> {
  const result = await db.query(
    `UPDATE endpoints SET circuit_open_until = $3
     WHERE id = $1 AND circuit_open_until <= $2`,
    [endpointId, now, reopensAt],
  );
  return result.rowCount === 1;
}
