// Consumes delivery messages with manual acks.
//
// - The ack is sent only after the outcome is stored. If the worker dies before that, the broker
//   redelivers the message to another worker: nothing is lost, at worst the receiver gets the
//   webhook twice.
// - One consumer per shard queue. Prefetch is per consumer, so it caps the unacked messages of
//   each shard separately: a shard with a huge backlog uses its own slots and cannot take the
//   ones of other shards. Without prefetch the broker pushes a whole queue to one worker while
//   the others sit idle.
// - A failed attempt with attempts left: the message is parked in the wait queue of its tier with
//   a jittered expiration (confirmed by the broker), then the original is acked. When it expires,
//   RabbitMQ routes it back to the shard it came from (it is parked with that shard's routing
//   key). A crash between the two steps leaves one extra message, so at worst one extra attempt,
//   never a lost delivery.
// - The last failed attempt, or an invalid message: rejected without requeue, so the main queue's
//   dead letter exchange moves it to the DLQ. Requeueing would loop forever.
// - Any other error (e.g. Postgres down) leaves the message unacked and calls onFatal; the
//   process exits and the broker hands the message to the next worker.
import type amqp from "amqplib";
import type pg from "pg";
import type { Logger } from "@event-dispatcher/shared/logger";
import { shardRoutingKey, type DeliveryRequestedMessage } from "@event-dispatcher/shared/messages";
import { maxAttempts, type Topology } from "@event-dispatcher/shared/topology";
import { retryDelayMs } from "./backoff.ts";
import { deliver } from "./deliver.ts";
import type { WorkerMetrics } from "./metrics.ts";

export interface ConsumerOptions {
  pool: pg.Pool;
  channel: amqp.ConfirmChannel; // confirms are needed to park retries safely
  topology: Topology;
  logger: Logger;
  timeoutMs: number;
  prefetch: number; // per shard
  random: () => number; // jitter source; Math.random in production
  onFatal: (error: unknown) => void;
  metrics: WorkerMetrics;
}

export interface Consumer {
  // Stops receiving new messages and waits for the ones in progress.
  stop(): Promise<void>;
}

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export function parseMessage(content: Buffer): DeliveryRequestedMessage | null {
  try {
    const parsed: unknown = JSON.parse(content.toString());
    if (typeof parsed !== "object" || parsed === null || !("deliveryId" in parsed)) return null;
    const { deliveryId } = parsed;
    return typeof deliveryId === "string" && UUID.test(deliveryId) ? { deliveryId } : null;
  } catch {
    return null;
  }
}

export async function startConsumer(options: ConsumerOptions): Promise<Consumer> {
  const { channel, logger, topology } = options;
  const attemptsAllowed = maxAttempts(topology);
  const inFlight = new Set<Promise<void>>();

  // Parks the message in the wait queue for the attempt that just failed. The shard's routing key
  // goes with it: the wait queue dead-letters the message with that key when it expires.
  async function scheduleRetry(message: amqp.ConsumeMessage, attemptNumber: number, shard: number): Promise<number> {
    const tier = topology.retries[attemptNumber - 1];
    if (!tier) throw new Error(`no retry tier for attempt ${attemptNumber}`);
    const delayMs = retryDelayMs(tier.delayMs, options.random);
    channel.publish(tier.exchange, shardRoutingKey(shard), message.content, {
      persistent: true,
      contentType: "application/json",
      expiration: String(delayMs),
    });
    await channel.waitForConfirms();
    return delayMs;
  }

  async function handle(message: amqp.ConsumeMessage, shard: number): Promise<void> {
    const parsed = parseMessage(message.content);
    let deliveryId: string | undefined;
    try {
      if (!parsed) {
        logger.warn("invalid message rejected", { messageId: message.properties.messageId, shard });
        channel.nack(message, false, false); // requeue: false → DLQ
        return;
      }
      deliveryId = parsed.deliveryId;
      const outcome = await deliver(options.pool, deliveryId, {
        timeoutMs: options.timeoutMs,
        maxAttempts: attemptsAllowed,
      });
      options.metrics.record(outcome);
      if (outcome.kind === "skipped") {
        logger.info("delivery skipped", { deliveryId, shard, reason: outcome.reason });
        channel.ack(message);
        return;
      }

      const context = {
        deliveryId,
        eventId: outcome.eventId,
        tenantId: outcome.tenantId,
        shard,
        attempt: outcome.attemptNumber,
        statusCode: outcome.statusCode,
        durationMs: outcome.durationMs,
        error: outcome.error,
      };
      if (outcome.status === "succeeded") {
        logger.info("delivery succeeded", context);
        channel.ack(message);
      } else if (outcome.status === "dead") {
        logger.error("delivery dead, moved to the DLQ", context);
        channel.nack(message, false, false); // requeue: false → DLQ
      } else {
        const retryInMs = await scheduleRetry(message, outcome.attemptNumber, shard);
        logger.warn("delivery failed, retry scheduled", { ...context, retryInMs });
        channel.ack(message);
      }
    } catch (error) {
      logger.error("delivery processing failed, message left unacked", {
        deliveryId,
        shard,
        error: error instanceof Error ? error.message : String(error),
      });
      options.onFatal(error);
    }
  }

  // global: false (the default) applies the limit to each consumer, that is, to each shard.
  await channel.prefetch(options.prefetch);
  const consumerTags: string[] = [];
  for (const [shard, queue] of topology.shards.entries()) {
    const { consumerTag } = await channel.consume(
      queue,
      (message) => {
        if (message === null) {
          options.onFatal(new Error("consumer cancelled by the broker"));
          return;
        }
        const task = handle(message, shard).finally(() => inFlight.delete(task));
        inFlight.add(task);
      },
      { noAck: false },
    );
    consumerTags.push(consumerTag);
  }

  return {
    async stop() {
      for (const consumerTag of consumerTags) await channel.cancel(consumerTag);
      await Promise.allSettled(inFlight);
    },
  };
}
