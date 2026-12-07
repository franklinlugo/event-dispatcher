// Consumes delivery messages with manual acks.
//
// - The ack is sent only after the outcome is stored. If the worker dies before that, the broker
//   redelivers the message to another worker: nothing is lost, at worst the receiver gets the
//   webhook twice.
// - Prefetch caps how many unacked messages this worker holds. Without it the broker pushes the
//   whole queue to one worker while the others sit idle.
// - An invalid message is rejected without requeue: requeueing it would loop forever.
// - Any other error (e.g. Postgres down) leaves the message unacked and calls onFatal; the
//   process exits and the broker hands the message to the next worker.
import type amqp from "amqplib";
import type pg from "pg";
import type { Logger } from "@event-dispatcher/shared/logger";
import type { DeliveryRequestedMessage } from "@event-dispatcher/shared/messages";
import { deliver } from "./deliver.ts";

export interface ConsumerOptions {
  pool: pg.Pool;
  channel: amqp.Channel;
  queue: string;
  logger: Logger;
  timeoutMs: number;
  prefetch: number;
  onFatal: (error: unknown) => void;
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
  const { channel, logger } = options;
  const inFlight = new Set<Promise<void>>();

  async function handle(message: amqp.ConsumeMessage): Promise<void> {
    const parsed = parseMessage(message.content);
    let deliveryId: string | undefined;
    try {
      if (!parsed) {
        logger.warn("invalid message rejected", { messageId: message.properties.messageId });
        channel.nack(message, false, false); // requeue: false
        return;
      }
      deliveryId = parsed.deliveryId;
      const outcome = await deliver(options.pool, deliveryId, { timeoutMs: options.timeoutMs });
      if (outcome.kind === "skipped") {
        logger.info("delivery skipped", { deliveryId, reason: outcome.reason });
      } else {
        const level = outcome.succeeded ? "info" : "warn";
        logger[level]("delivery attempted", {
          deliveryId,
          eventId: outcome.eventId,
          tenantId: outcome.tenantId,
          attempt: outcome.attemptNumber,
          statusCode: outcome.statusCode,
          durationMs: outcome.durationMs,
          error: outcome.error,
        });
      }
      channel.ack(message);
    } catch (error) {
      logger.error("delivery processing failed, message left unacked", {
        deliveryId,
        error: error instanceof Error ? error.message : String(error),
      });
      options.onFatal(error);
    }
  }

  await channel.prefetch(options.prefetch);
  const { consumerTag } = await channel.consume(
    options.queue,
    (message) => {
      if (message === null) {
        options.onFatal(new Error("consumer cancelled by the broker"));
        return;
      }
      const task = handle(message).finally(() => inFlight.delete(task));
      inFlight.add(task);
    },
    { noAck: false },
  );

  return {
    async stop() {
      await channel.cancel(consumerTag);
      await Promise.allSettled(inFlight);
    },
  };
}
