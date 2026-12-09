// Delivers one delivery: load it, skip it if there is nothing to do, POST it, record the result.
//
// The status check makes duplicates harmless. At-least-once means the same deliveryId can
// arrive twice (publisher re-sent it, or the broker redelivered after a crash before the ack);
// the second time the delivery is already "succeeded" (or "dead") and nothing is sent.
//
// Every failed attempt is retryable: network errors, timeouts and any non-2xx, 4xx included.
// A receiver's 404 or 401 is often a deploy or a config change in progress, and giving up on the
// first attempt would lose an event that a retry minutes later would deliver.
//
// An endpoint whose circuit is open is not called: the attempt fails at once (see
// circuit-breaker.ts).
import type pg from "pg";
import { CIRCUIT_FAILURE_THRESHOLD, CIRCUIT_OPEN_ERROR, circuitReopensAt, mayCallEndpoint } from "./circuit-breaker.ts";
import { loadDelivery, recordAttempt, type DeliveryStatus } from "./queries.ts";
import { sendWebhook, type AttemptResult } from "./send-webhook.ts";
import { signWebhook } from "./signature.ts";

export type DeliverOutcome =
  | { kind: "skipped"; reason: "not_found" | "already_succeeded" | "dead" }
  | ({
      kind: "attempted";
      attemptNumber: number;
      status: DeliveryStatus; // after this attempt: succeeded, retrying, or dead
      eventId: string;
      tenantId: string;
    } & AttemptResult);

export async function deliver(
  pool: pg.Pool,
  deliveryId: string,
  options: { timeoutMs: number; maxAttempts: number; now?: () => Date },
): Promise<DeliverOutcome> {
  const delivery = await loadDelivery(pool, deliveryId);
  if (!delivery) return { kind: "skipped", reason: "not_found" };
  if (delivery.status === "succeeded") return { kind: "skipped", reason: "already_succeeded" };
  if (delivery.status === "dead") return { kind: "skipped", reason: "dead" };

  const now = options.now?.() ?? new Date();
  const endpoint = { id: delivery.endpointId, circuitOpenUntil: delivery.circuitOpenUntil };
  if (!(await mayCallEndpoint(pool, endpoint, now))) {
    const attempt: AttemptResult = { succeeded: false, statusCode: null, durationMs: 0, error: CIRCUIT_OPEN_ERROR };
    const { attemptNumber, status } = await recordAttempt(pool, deliveryId, attempt, options.maxAttempts, null);
    return { kind: "attempted", attemptNumber, status, eventId: delivery.eventId, tenantId: delivery.tenantId, ...attempt };
  }

  // Standard Webhooks: the body carries the event time; the headers carry the attempt time and
  // a signature over the exact body string sent.
  const body = JSON.stringify({ type: delivery.type, timestamp: delivery.createdAt.toISOString(), data: delivery.payload });
  const headers = signWebhook({
    id: delivery.eventId,
    timestamp: Math.floor(now.getTime() / 1000),
    body,
    secret: delivery.secret,
  });
  const attempt = await sendWebhook(delivery.url, body, headers, options.timeoutMs);
  const { attemptNumber, status } = await recordAttempt(pool, deliveryId, attempt, options.maxAttempts, {
    endpointId: delivery.endpointId,
    failureThreshold: CIRCUIT_FAILURE_THRESHOLD,
    reopensAt: circuitReopensAt(now),
  });
  return { kind: "attempted", attemptNumber, status, eventId: delivery.eventId, tenantId: delivery.tenantId, ...attempt };
}
