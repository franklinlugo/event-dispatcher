// Delivers one delivery: load it, skip it if there is nothing to do, POST it, record the result.
//
// The status check makes duplicates harmless. At-least-once means the same deliveryId can
// arrive twice (publisher re-sent it, or the broker redelivered after a crash before the ack);
// the second time the delivery is already "succeeded" and nothing is sent.
import type pg from "pg";
import { loadDelivery, recordAttempt } from "./queries.ts";
import { sendWebhook, type AttemptResult } from "./send-webhook.ts";

export type DeliverOutcome =
  | { kind: "skipped"; reason: "not_found" | "already_succeeded" | "dead" }
  | ({ kind: "attempted"; attemptNumber: number; eventId: string; tenantId: string } & AttemptResult);

export async function deliver(pool: pg.Pool, deliveryId: string, options: { timeoutMs: number }): Promise<DeliverOutcome> {
  const delivery = await loadDelivery(pool, deliveryId);
  if (!delivery) return { kind: "skipped", reason: "not_found" };
  if (delivery.status === "succeeded") return { kind: "skipped", reason: "already_succeeded" };
  if (delivery.status === "dead") return { kind: "skipped", reason: "dead" };

  // Body follows the Standard Webhooks shape. Signature headers arrive in phase 2.
  const body = JSON.stringify({ type: delivery.type, timestamp: delivery.createdAt.toISOString(), data: delivery.payload });
  const attempt = await sendWebhook(delivery.url, body, options.timeoutMs);
  const attemptNumber = await recordAttempt(pool, deliveryId, attempt);
  return { kind: "attempted", attemptNumber, eventId: delivery.eventId, tenantId: delivery.tenantId, ...attempt };
}
