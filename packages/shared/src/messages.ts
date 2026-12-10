// Message contract between the API (writes the outbox), the publisher, and the worker.
// Messages are thin: they carry only ids. The worker loads everything else from Postgres,
// so secrets never travel through the broker and a retried message never uses stale data.
//
// Deliveries are sharded by tenant: each tenant always lands in the same one of
// DELIVERY_SHARD_COUNT queues, and workers consume every shard with their own prefetch. A tenant
// with a huge backlog fills its shard only; tenants on other shards keep being delivered.
import { createHash } from "node:crypto";

// Routing key prefix of delivery messages. The bare key is the pre-sharding one: it stays bound
// to shard 0 so outbox rows written before sharding are still delivered, not dropped.
export const DELIVERY_REQUESTED = "delivery.requested";

export const DELIVERY_SHARD_COUNT = 8;

export interface DeliveryRequestedMessage {
  deliveryId: string;
}

// A stable hash of the tenant id, so a tenant never moves between shards.
export function tenantShard(tenantId: string, shardCount: number = DELIVERY_SHARD_COUNT): number {
  return createHash("sha256").update(tenantId).digest().readUInt32BE(0) % shardCount;
}

export function shardRoutingKey(shard: number): string {
  return `${DELIVERY_REQUESTED}.${shard}`;
}

// Kafka topic with one message per delivery attempt, for analytics consumers. Unlike the
// RabbitMQ messages these carry the data (never the event payload or secrets): consumers of the
// stream must not query our database. The key is the tenant id, so one tenant's results land in
// one partition, in order.
export const DELIVERY_RESULTS_TOPIC = "delivery.results";

export interface DeliveryResultMessage {
  // `${deliveryId}:${attemptNumber}`, unique per attempt. The stream is at-least-once, so
  // consumers drop a message whose resultId they have already processed.
  resultId: string;
  tenantId: string;
  eventId: string;
  deliveryId: string;
  endpointId: string;
  attemptNumber: number;
  succeeded: boolean;
  statusCode: number | null; // null when there was no HTTP response
  durationMs: number;
  error: string | null;
  deliveryStatus: "succeeded" | "retrying" | "dead"; // the delivery's status after this attempt
  attemptedAt: string; // ISO 8601
}
