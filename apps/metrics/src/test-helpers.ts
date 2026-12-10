// Shared setup for metrics tests.
import { randomUUID } from "node:crypto";
import type pg from "pg";
import type { DeliveryResultMessage } from "@event-dispatcher/shared/messages";

export async function resetMetrics(pool: pg.Pool): Promise<void> {
  await pool.query("TRUNCATE metrics_processed_results, endpoint_metrics_hourly");
}

// A valid result message; `overrides` changes only the fields a test cares about.
export function result(overrides: Partial<DeliveryResultMessage> = {}): DeliveryResultMessage {
  const deliveryId = overrides.deliveryId ?? randomUUID();
  const attemptNumber = overrides.attemptNumber ?? 1;
  return {
    resultId: `${deliveryId}:${attemptNumber}`,
    tenantId: "11111111-1111-4111-8111-111111111111",
    eventId: randomUUID(),
    deliveryId,
    endpointId: "22222222-2222-4222-8222-222222222222",
    attemptNumber,
    succeeded: true,
    statusCode: 200,
    durationMs: 100,
    error: null,
    deliveryStatus: "succeeded",
    attemptedAt: "2026-12-09T10:15:00.000Z",
    ...overrides,
  };
}

export async function hourlyRows(pool: pg.Pool) {
  const { rows } = await pool.query(
    `SELECT tenant_id, endpoint_id, hour, attempts, succeeded, failed, deliveries_dead, total_duration_ms::int
     FROM endpoint_metrics_hourly
     ORDER BY hour, endpoint_id`,
  );
  return rows;
}

// Polls `check` until it returns true, or fails after `timeoutMs`.
export async function waitFor(what: string, check: () => Promise<boolean>, timeoutMs = 20_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!(await check())) {
    if (Date.now() > deadline) throw new Error(`Timed out waiting for ${what}`);
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
}
