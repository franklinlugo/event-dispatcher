// RabbitMQ topology for deliveries. Publisher and worker both declare it on startup, so either can
// start first; declarations are idempotent.
//
//                            delivery.requested.N
//   publisher ──► [exchange "deliveries"] ──────────► [deliveries.requested.N] ──► worker
//                          ▲                           (one queue per shard)  │ nack (no requeue)
//                          │ when the expiration passes (DLX),                ▼
//                          │ with the message's own routing key        [deliveries.dead]  (DLQ)
//   worker ──failed──► [exchange + queue deliveries.wait.N]  (no consumers)
//
// - Shards: a tenant always maps to the same shard (see messages.ts) and the worker consumes every
//   shard with its own prefetch, so one tenant's backlog cannot delay tenants on other shards.
// - Declared before publishing: RabbitMQ silently drops a message whose routing key matches no
//   queue, and still confirms it. The pre-sharding key stays bound to shard 0 for that reason.
// - One wait queue per retry tier: RabbitMQ only expires the message at the head of a queue, so a
//   short wait queued behind a long one would be blocked. Inside one tier all waits are similar
//   (base delay plus jitter), so the blocking is bounded by that tier's jitter.
// - Retries keep their shard: the worker publishes a failed message to the tier's fanout exchange
//   with the shard's routing key, and the wait queue has no dead-letter routing key, so RabbitMQ
//   dead-letters the message with that same key and it lands back in its shard. Five wait queues
//   serve every shard.
// - Queue arguments cannot change once a queue exists. Changing them needs the queue deleted (dev)
//   or a RabbitMQ policy (production). That is why the wait queues are not named retry.N: the old
//   retry queues had a fixed dead-letter routing key.
import type amqp from "amqplib";
import { DELIVERY_REQUESTED, DELIVERY_SHARD_COUNT, shardRoutingKey } from "./messages.ts";

export interface RetryTier {
  exchange: string; // fanout exchange the worker publishes to; it feeds the queue below
  queue: string;
  delayMs: number; // base wait before the next attempt; the worker adds jitter
}

export interface Topology {
  exchange: string;
  shards: string[]; // the queues the worker consumes; shards[i] receives shardRoutingKey(i)
  deadLetterQueue: string;
  retries: RetryTier[]; // retries[0] is used after attempt 1 fails, and so on
}

// Base waits between attempts: 6 attempts over about 2.5 hours.
export const RETRY_DELAYS_MS = [10_000, 60_000, 5 * 60_000, 30 * 60_000, 2 * 60 * 60_000];

// The worker spreads each wait over ±20% of its base (see the worker's backoff.ts). The
// publisher's stale delivery sweep needs the longest possible wait, so the value lives here.
export const RETRY_JITTER = 0.2;

export function deliveriesTopology(
  prefix: string,
  retryDelaysMs: number[],
  shardCount: number = DELIVERY_SHARD_COUNT,
): Topology {
  return {
    exchange: prefix,
    shards: Array.from({ length: shardCount }, (_, shard) => `${prefix}.requested.${shard}`),
    deadLetterQueue: `${prefix}.dead`,
    retries: retryDelaysMs.map((delayMs, index) => {
      const name = `${prefix}.wait.${index + 1}`;
      return { exchange: name, queue: name, delayMs };
    }),
  };
}

export const DELIVERIES_TOPOLOGY = deliveriesTopology("deliveries", RETRY_DELAYS_MS);

// A delivery gets one first attempt plus one per retry tier.
export function maxAttempts(topology: Topology): number {
  return topology.retries.length + 1;
}

export async function assertTopology(channel: amqp.Channel, topology: Topology): Promise<void> {
  // durable: exchanges and queues survive a broker restart.
  await channel.assertExchange(topology.exchange, "direct", { durable: true });
  await channel.assertQueue(topology.deadLetterQueue, { durable: true });
  // A message rejected without requeue goes to the DLQ through the default exchange ("").
  for (const [shard, queue] of topology.shards.entries()) {
    await channel.assertQueue(queue, {
      durable: true,
      arguments: { "x-dead-letter-exchange": "", "x-dead-letter-routing-key": topology.deadLetterQueue },
    });
    await channel.bindQueue(queue, topology.exchange, shardRoutingKey(shard));
  }
  const [firstShard] = topology.shards;
  if (firstShard) await channel.bindQueue(firstShard, topology.exchange, DELIVERY_REQUESTED);
  // Nobody consumes a wait queue. When a message expires it is dead-lettered to the main exchange
  // with its own routing key (no x-dead-letter-routing-key), so it returns to its shard.
  for (const tier of topology.retries) {
    await channel.assertExchange(tier.exchange, "fanout", { durable: true });
    await channel.assertQueue(tier.queue, {
      durable: true,
      arguments: { "x-dead-letter-exchange": topology.exchange },
    });
    await channel.bindQueue(tier.queue, tier.exchange, "");
  }
}

// For tests: removes everything assertTopology created.
export async function deleteTopology(channel: amqp.Channel, topology: Topology): Promise<void> {
  for (const queue of [...topology.shards, topology.deadLetterQueue, ...topology.retries.map((tier) => tier.queue)]) {
    await channel.deleteQueue(queue);
  }
  for (const tier of topology.retries) await channel.deleteExchange(tier.exchange);
  await channel.deleteExchange(topology.exchange);
}
