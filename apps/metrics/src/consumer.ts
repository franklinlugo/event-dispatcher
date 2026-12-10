// Kafka consumer for delivery.results: every message is applied to the hourly metrics, and only
// then its offset is committed.
//
// Consumer group: all metrics processes share one group id, and Kafka gives each partition to
// exactly one of them. Another group (alerts, a data warehouse) would read the same messages
// with its own offsets, without affecting this one.
//
// Failure scenarios:
// - Crash after the Postgres commit but before the offset commit: the message is read again
//   and applyResult drops it as a duplicate (at-least-once, counted once).
// - Postgres down: the handler throws, the offset is not committed, and the client reads the
//   same message again, so no result is skipped while the database is away.
// - Invalid message: a bug on the producer side. It is logged and its offset committed, so one
//   bad message cannot block its partition forever.
import type { KafkaJS } from "@confluentinc/kafka-javascript";
import type pg from "pg";
import type { Logger } from "@event-dispatcher/shared/logger";
import { applyResult } from "./aggregate.ts";
import { parseResult } from "./parse-result.ts";

export interface MetricsConsumerOptions {
  kafka: KafkaJS.Kafka;
  pool: pg.Pool;
  logger: Logger;
  topic: string;
  groupId: string;
}

export async function startMetricsConsumer(options: MetricsConsumerOptions): Promise<{ stop(): Promise<void> }> {
  const { logger, pool } = options;
  // autoCommit off: the default commits on a timer, whether or not the message was processed.
  // fromBeginning: a new group starts at the oldest message the topic still has.
  const consumer = options.kafka.consumer({
    kafkaJS: { groupId: options.groupId, fromBeginning: true, autoCommit: false },
  });
  await consumer.connect();
  await consumer.subscribe({ topics: [options.topic] });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const context = { topic, partition, offset: message.offset };
      const result = parseResult(message.value);
      if (!result) {
        logger.warn("invalid result message skipped", context);
      } else {
        try {
          const outcome = await applyResult(pool, result);
          logger.debug(`result ${outcome}`, { ...context, resultId: result.resultId, tenantId: result.tenantId });
        } catch (error) {
          logger.error("result not applied, will retry", {
            ...context,
            resultId: result.resultId,
            error: error instanceof Error ? error.message : String(error),
          });
          throw error; // not committed: the client reads this message again
        }
      }
      // The committed offset is the next one to read, hence + 1.
      await consumer.commitOffsets([{ topic, partition, offset: (BigInt(message.offset) + 1n).toString() }]);
    },
  });

  return { stop: () => consumer.disconnect() };
}
