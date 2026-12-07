// Delivers one delivery: load it, skip it if there is nothing to do, POST it, record the result.
//
// The status check makes duplicates harmless. At-least-once means the same deliveryId can
// arrive twice (publisher re-sent it, or the broker redelivered after a crash before the ack);
// the second time the delivery is already "succeeded" (or "dead") and nothing is sent.
//
// Every failed attempt is retryable: network errors, timeouts and any non-2xx, 4xx included.
// A receiver's 404 or 401 is often a deploy or a config change in progress, and giving up on the
// first attempt would lose an event that a retry minutes later would deliver.
import type pg from "pg";
import { loadDelivery, recordAttempt, type DeliveryStatus } from "./queries.ts";
import { sendWebhook, type AttemptResult } from "./send-webhook.ts";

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
  options: { timeoutMs: number; maxAttempts: number },
): Promise<DeliverOutcome> {
  const delivery = await loadDelivery(pool, deliveryId);
  if (!delivery) return { kind: "skipped", reason: "not_found" };
  if (delivery.status === "succeeded") return { kind: "skipped", reason: "already_succeeded" };
  if (delivery.status === "dead") return { kind: "skipped", reason: "dead" };

  // Body follows the Standard Webhooks shape. Signature headers arrive in phase 2.
  const body = JSON.stringify({ type: delivery.type, timestamp: delivery.createdAt.toISOString(), data: delivery.payload });
  const attempt = await sendWebhook(delivery.url, body, options.timeoutMs);
  const { attemptNumber, status } = await recordAttempt(pool, deliveryId, attempt, options.maxAttempts);
  return { kind: "attempted", attemptNumber, status, eventId: delivery.eventId, tenantId: delivery.tenantId, ...attempt };
}
