// Stale delivery sweep: the safety net for a delivery message the broker lost.
//
// The outbox guarantees a message reaches RabbitMQ once, but nothing watched it after that. If the
// broker loses it (a disk that did not keep it, a node lost with its unreplicated queue), the
// delivery stays "pending" or "retrying" forever and nobody notices. The chaos test
// (`npm run chaos -- message-loss`) shows exactly that.
//
// A delivery is stale when nothing happened to it for longer than it could legitimately wait:
// - pending: no attempt yet, so it only waits for a worker; stale after the grace period.
// - retrying after attempt N: its message waits in the wait queue of tier N for up to the tier's
//   delay plus jitter; stale after that plus the grace period.
// A pending delivery whose outbox row is still unpublished is not stale: the publisher has it.
//
// For each stale delivery the sweep writes a new outbox row, so the message goes out through the
// normal publisher path, and touches updated_at, so the same delivery is not swept again until
// another grace period passes. A worker that finishes the delivery also touches it.
//
// Republishing is safe because workers are idempotent: if the original message was only slow, not
// lost, the second one finds the delivery succeeded and is skipped. The cost is an extra message,
// so the grace must cover normal delays (the worker's HTTP timeout, a short queue backlog).
import type pg from "pg";
import { withTransaction } from "@event-dispatcher/shared/db/transaction";
import { shardRoutingKey, tenantShard } from "@event-dispatcher/shared/messages";
import { RETRY_JITTER } from "@event-dispatcher/shared/topology";

export interface StaleDelivery {
  deliveryId: string;
  status: "pending" | "retrying";
  attemptCount: number;
}

export interface SweepOptions {
  now: Date;
  graceMs: number;
  retryDelaysMs: number[]; // base delay of each retry tier, as in the topology
  batchSize: number;
}

export async function sweepStaleDeliveries(pool: pg.Pool, options: SweepOptions): Promise<StaleDelivery[]> {
  // Longest legitimate wait by attempt count: index 0 is a pending delivery, index N the wait
  // after attempt N. A count past the last tier gets NULL in SQL, so it is never selected.
  const longestWaitMs = [0, ...options.retryDelaysMs.map((delayMs) => delayMs * (1 + RETRY_JITTER))];

  return withTransaction(pool, async (client) => {
    // SKIP LOCKED: a delivery a worker is recording right now is skipped, not waited for.
    const { rows } = await client.query<{
      id: string;
      status: StaleDelivery["status"];
      attempt_count: number;
      tenant_id: string;
    }>(
      `SELECT d.id, d.status, d.attempt_count, e.tenant_id
       FROM deliveries d
       JOIN events e ON e.id = d.event_id
       WHERE d.status IN ('pending', 'retrying')
         AND d.updated_at < $1::timestamptz
             - (($2::float8[])[d.attempt_count + 1] + $3) * interval '1 millisecond'
         AND NOT EXISTS (
           SELECT 1 FROM outbox o
           WHERE o.published_at IS NULL AND o.payload ->> 'deliveryId' = d.id::text
         )
       ORDER BY d.updated_at
       LIMIT $4
       FOR UPDATE OF d SKIP LOCKED`,
      [options.now, longestWaitMs, options.graceMs, options.batchSize],
    );
    if (rows.length === 0) return [];

    const ids = rows.map((row) => row.id);
    await client.query("UPDATE deliveries SET updated_at = $1 WHERE id = ANY($2::uuid[])", [options.now, ids]);
    // Same thin message and routing key the API writes (see the API's insertOutboxMessages).
    await client.query(
      `INSERT INTO outbox (routing_key, payload)
       SELECT routing_key, jsonb_build_object('deliveryId', delivery_id)
       FROM unnest($1::text[], $2::uuid[]) AS stale (routing_key, delivery_id)`,
      [rows.map((row) => shardRoutingKey(tenantShard(row.tenant_id))), ids],
    );
    return rows.map((row) => ({ deliveryId: row.id, status: row.status, attemptCount: row.attempt_count }));
  });
}
