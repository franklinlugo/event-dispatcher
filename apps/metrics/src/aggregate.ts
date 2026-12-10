// Adds one delivery result to its endpoint's hourly metrics, exactly once per resultId.
//
// The stream is at-least-once: the relay can re-send a batch, and Kafka redelivers messages
// whose offset was not committed. Both arrive as the same resultId, so the result is first
// claimed in metrics_processed_results (ON CONFLICT DO NOTHING: the insert itself decides, even
// with two consumers racing), and only the claimer adds to the counters, in the same transaction.
// If adding fails, the claim rolls back with it and the redelivered message is counted then.
import type pg from "pg";
import { withTransaction } from "@event-dispatcher/shared/db/transaction";
import type { DeliveryResultMessage } from "@event-dispatcher/shared/messages";

export async function applyResult(pool: pg.Pool, result: DeliveryResultMessage): Promise<"applied" | "duplicate"> {
  return withTransaction(pool, async (client) => {
    const claimed = await client.query(
      "INSERT INTO metrics_processed_results (result_id) VALUES ($1) ON CONFLICT (result_id) DO NOTHING",
      [result.resultId],
    );
    if (claimed.rowCount === 0) return "duplicate";

    await client.query(
      `INSERT INTO endpoint_metrics_hourly
         (tenant_id, endpoint_id, hour, attempts, succeeded, failed, deliveries_dead, total_duration_ms)
       VALUES ($1, $2, date_trunc('hour', $3::timestamptz, 'UTC'), 1, $4, $5, $6, $7)
       ON CONFLICT (tenant_id, endpoint_id, hour) DO UPDATE SET
         attempts = endpoint_metrics_hourly.attempts + 1,
         succeeded = endpoint_metrics_hourly.succeeded + EXCLUDED.succeeded,
         failed = endpoint_metrics_hourly.failed + EXCLUDED.failed,
         deliveries_dead = endpoint_metrics_hourly.deliveries_dead + EXCLUDED.deliveries_dead,
         total_duration_ms = endpoint_metrics_hourly.total_duration_ms + EXCLUDED.total_duration_ms`,
      [
        result.tenantId,
        result.endpointId,
        result.attemptedAt,
        result.succeeded ? 1 : 0,
        result.succeeded ? 0 : 1,
        result.deliveryStatus === "dead" ? 1 : 0,
        result.durationMs,
      ],
    );
    return "applied";
  });
}
