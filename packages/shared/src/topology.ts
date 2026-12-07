// RabbitMQ topology for deliveries. Publisher and worker both declare it on startup, so either can
// start first; declarations are idempotent.
//
//   publisher ──► [exchange "deliveries"] ──delivery.requested──► [deliveries.requested] ──► worker
//                          ▲                                                │ nack (no requeue)
//                          │ when the expiration passes (DLX)               ▼
//   worker ──failed──► [deliveries.retry.N]  (no consumers)          [deliveries.dead]  (DLQ)
//
// - Declared before publishing: RabbitMQ silently drops a message whose routing key matches no
//   queue, and still confirms it.
// - One retry queue per tier: RabbitMQ only expires the message at the head of a queue, so a short
//   wait queued behind a long one would be blocked. Inside one tier all waits are similar (base
//   delay plus jitter), so the blocking is bounded by that tier's jitter.
// - Queue arguments cannot change once a queue exists. Changing them needs the queue deleted (dev)
//   or a RabbitMQ policy (production).
import type amqp from "amqplib";
import { DELIVERY_REQUESTED } from "./messages.ts";

export interface RetryTier {
  queue: string;
  delayMs: number; // base wait before the next attempt; the worker adds jitter
}

export interface Topology {
  exchange: string;
  queue: string; // the queue the worker consumes
  deadLetterQueue: string;
  retries: RetryTier[]; // retries[0] is used after attempt 1 fails, and so on
}

// Base waits between attempts: 6 attempts over about 2.5 hours.
export const RETRY_DELAYS_MS = [10_000, 60_000, 5 * 60_000, 30 * 60_000, 2 * 60 * 60_000];

export function deliveriesTopology(prefix: string, retryDelaysMs: number[]): Topology {
  return {
    exchange: prefix,
    queue: `${prefix}.requested`,
    deadLetterQueue: `${prefix}.dead`,
    retries: retryDelaysMs.map((delayMs, index) => ({ queue: `${prefix}.retry.${index + 1}`, delayMs })),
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
  await channel.assertQueue(topology.queue, {
    durable: true,
    arguments: { "x-dead-letter-exchange": "", "x-dead-letter-routing-key": topology.deadLetterQueue },
  });
  await channel.bindQueue(topology.queue, topology.exchange, DELIVERY_REQUESTED);
  // Nobody consumes a retry queue. When a message expires it is dead-lettered back to the main
  // exchange with the normal routing key, so it lands in the main queue again.
  for (const tier of topology.retries) {
    await channel.assertQueue(tier.queue, {
      durable: true,
      arguments: { "x-dead-letter-exchange": topology.exchange, "x-dead-letter-routing-key": DELIVERY_REQUESTED },
    });
  }
}

// For tests: removes everything assertTopology created.
export async function deleteTopology(channel: amqp.Channel, topology: Topology): Promise<void> {
  for (const queue of [topology.queue, topology.deadLetterQueue, ...topology.retries.map((tier) => tier.queue)]) {
    await channel.deleteQueue(queue);
  }
  await channel.deleteExchange(topology.exchange);
}
