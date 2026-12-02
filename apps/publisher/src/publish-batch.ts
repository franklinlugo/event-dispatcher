// Polling publisher: moves one batch of outbox rows to RabbitMQ.
//
// Inside one transaction it locks a batch of pending rows, publishes them, waits for the
// broker to confirm every message, and only then marks the rows as published.
//
// Failure scenarios:
// - Broker down or message rejected: waitForConfirms throws, the transaction rolls back, and
//   the rows stay pending for the next attempt. Nothing is lost.
// - Crash after the confirms but before COMMIT: the rows stay pending and are published again.
//   This is a duplicate, never a loss (at-least-once). Consumers must be idempotent.
// - Several publishers: FOR UPDATE SKIP LOCKED gives each one different rows instead of
//   publishing the same rows twice or waiting on each other.
import type amqp from "amqplib";
import type pg from "pg";
import { withTransaction } from "@event-dispatcher/shared/db/transaction";

interface OutboxRow {
  id: string; // bigint comes back from pg as a string
  routing_key: string;
  payload: unknown;
}

export async function publishBatch(
  pool: pg.Pool,
  channel: amqp.ConfirmChannel,
  options: { exchange: string; batchSize: number },
): Promise<number> {
  return withTransaction(pool, async (client) => {
    const { rows } = await client.query<OutboxRow>(
      `SELECT id, routing_key, payload
       FROM outbox
       WHERE published_at IS NULL
       ORDER BY id
       LIMIT $1
       FOR UPDATE SKIP LOCKED`,
      [options.batchSize],
    );
    if (rows.length === 0) return 0;

    for (const row of rows) {
      channel.publish(options.exchange, row.routing_key, Buffer.from(JSON.stringify(row.payload)), {
        persistent: true, // written to disk by the broker, survives a restart
        contentType: "application/json",
        messageId: row.id, // the outbox id, so duplicates can be traced back to one row
      });
    }
    // Resolves once the broker has acknowledged every message published on this channel;
    // rejects if any was rejected or the channel closed.
    await channel.waitForConfirms();

    await client.query("UPDATE outbox SET published_at = now() WHERE id = ANY($1::bigint[])", [
      rows.map((row) => row.id),
    ]);
    return rows.length;
  });
}
