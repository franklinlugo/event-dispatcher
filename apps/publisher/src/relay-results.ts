// Result relay: moves one batch of result_outbox rows to Kafka. Same shape as publishBatch,
// with Kafka in place of RabbitMQ.
//
// Inside one transaction it locks a batch of pending rows, sends them, waits until Kafka has
// stored every message (acks from all in-sync replicas), and only then marks the rows published.
//
// Failure scenarios:
// - Kafka down or topic missing: send rejects after the message timeout, the transaction rolls
//   back, and the rows stay pending for the next attempt. Nothing is lost.
// - Crash after Kafka stored the messages but before COMMIT: the rows are sent again. A
//   duplicate, never a loss (at-least-once); consumers drop repeated resultIds.
// - Several relays: FOR UPDATE SKIP LOCKED gives each one different rows. Each relay keeps its
//   batch in order, but two relays can interleave one tenant's results, so consumers must not
//   rely on strict order across batches (attemptNumber and attemptedAt say the real order).
import type { KafkaJS } from "@confluentinc/kafka-javascript";
import type pg from "pg";
import { withTransaction } from "@event-dispatcher/shared/db/transaction";

interface ResultRow {
  id: string; // bigint comes back from pg as a string
  topic: string;
  message_key: string;
  payload: unknown;
}

// acks -1: Kafka confirms once every in-sync replica has the message. The idempotent producer
// stops its own internal retries from writing a message twice or out of order. The message
// timeout bounds how long a batch holds its rows locked while Kafka is unreachable (the
// librdkafka default is 5 minutes).
export function resultProducer(kafka: KafkaJS.Kafka, options: { messageTimeoutMs: number }): KafkaJS.Producer {
  return kafka.producer({
    "message.timeout.ms": options.messageTimeoutMs,
    kafkaJS: { acks: -1, idempotent: true },
  });
}

export async function relayResults(
  pool: pg.Pool,
  producer: KafkaJS.Producer,
  options: { batchSize: number },
): Promise<number> {
  return withTransaction(pool, async (client) => {
    const { rows } = await client.query<ResultRow>(
      `SELECT id, topic, message_key, payload
       FROM result_outbox
       WHERE published_at IS NULL
       ORDER BY id
       LIMIT $1
       FOR UPDATE SKIP LOCKED`,
      [options.batchSize],
    );
    if (rows.length === 0) return 0;

    // One sendBatch keeps the rows' order within each topic and partition.
    const byTopic = new Map<string, KafkaJS.Message[]>();
    for (const row of rows) {
      const messages = byTopic.get(row.topic) ?? [];
      messages.push({ key: row.message_key, value: JSON.stringify(row.payload) });
      byTopic.set(row.topic, messages);
    }
    await producer.sendBatch({
      topicMessages: [...byTopic].map(([topic, messages]) => ({ topic, messages })),
    });

    await client.query("UPDATE result_outbox SET published_at = now() WHERE id = ANY($1::bigint[])", [
      rows.map((row) => row.id),
    ]);
    return rows.length;
  });
}
