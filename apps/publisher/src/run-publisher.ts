// The polling loop, shared by the RabbitMQ outbox publisher and the Kafka result relay; main.ts
// runs one loop for each, so a broker outage stalls only its own loop. A full batch means more
// rows are probably waiting, so it runs again right away; otherwise it sleeps for one poll
// interval. A failed batch is logged and retried on the next tick: its rows stay pending, so
// retrying is always safe.
import { setTimeout as sleep } from "node:timers/promises";
import type { Logger } from "@event-dispatcher/shared/logger";

export interface PollingLoopOptions {
  name: string; // used in log messages, e.g. "outbox" or "result outbox"
  runBatch: () => Promise<number>; // publishes one batch, returns how many rows it published
  logger: Logger;
  batchSize: number;
  pollIntervalMs: number;
  signal: AbortSignal; // aborted on shutdown; the current batch finishes first
}

export async function runPollingLoop(options: PollingLoopOptions): Promise<void> {
  const { logger, name, signal } = options;
  while (!signal.aborted) {
    let published = 0;
    try {
      published = await options.runBatch();
      if (published > 0) logger.info(`${name} batch published`, { count: published });
    } catch (error) {
      logger.error(`${name} batch failed`, { error: error instanceof Error ? error.message : String(error) });
    }
    if (published < options.batchSize) {
      await sleep(options.pollIntervalMs, undefined, { signal }).catch(() => {}); // rejects on abort
    }
  }
}
