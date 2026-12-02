// The polling loop. A full batch means more rows are probably waiting, so it publishes again
// right away; otherwise it sleeps for one poll interval. A failed batch is logged and retried
// on the next tick: its rows stay pending, so retrying is always safe.
import { setTimeout as sleep } from "node:timers/promises";
import type amqp from "amqplib";
import type pg from "pg";
import type { Logger } from "@event-dispatcher/shared/logger";
import { publishBatch } from "./publish-batch.ts";

export interface PublisherOptions {
  pool: pg.Pool;
  channel: amqp.ConfirmChannel;
  logger: Logger;
  exchange: string;
  batchSize: number;
  pollIntervalMs: number;
  signal: AbortSignal; // aborted on shutdown; the current batch finishes first
}

export async function runPublisher(options: PublisherOptions): Promise<void> {
  const { logger, signal } = options;
  while (!signal.aborted) {
    let published = 0;
    try {
      published = await publishBatch(options.pool, options.channel, options);
      if (published > 0) logger.info("outbox batch published", { count: published });
    } catch (error) {
      logger.error("outbox batch failed", { error: error instanceof Error ? error.message : String(error) });
    }
    if (published < options.batchSize) {
      await sleep(options.pollIntervalMs, undefined, { signal }).catch(() => {}); // rejects on abort
    }
  }
}
