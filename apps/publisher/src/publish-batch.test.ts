import { randomUUID } from "node:crypto";
import amqp from "amqplib";
import pg from "pg";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { requiredEnv } from "@event-dispatcher/shared/config";
import { testDatabaseUrl } from "@event-dispatcher/shared/db/test-database";
import { DELIVERY_REQUESTED } from "@event-dispatcher/shared/messages";
import { publishBatch } from "./publish-batch.ts";
import { assertTopology, type Topology } from "@event-dispatcher/shared/topology";

// Each run uses its own exchange and queue, so tests never touch the development queue.
const topology: Topology = { exchange: `test.deliveries.${randomUUID()}`, queue: `test.deliveries.${randomUUID()}` };

let pool: pg.Pool;
let connection: amqp.ChannelModel;
const channels: amqp.ConfirmChannel[] = [];

async function openChannel(): Promise<amqp.ConfirmChannel> {
  const channel = await connection.createConfirmChannel();
  // A channel the broker closes (e.g. publishing to a missing exchange) emits "error";
  // without a listener Node would treat it as an uncaught exception.
  channel.on("error", () => {});
  channels.push(channel);
  return channel;
}

async function insertOutbox(count: number): Promise<string[]> {
  const result = await pool.query<{ id: string }>(
    `INSERT INTO outbox (routing_key, payload)
     SELECT $1, jsonb_build_object('deliveryId', gen_random_uuid())
     FROM generate_series(1, $2::int)
     RETURNING id`,
    [DELIVERY_REQUESTED, count],
  );
  return result.rows.map((row) => row.id);
}

async function pendingIds(): Promise<string[]> {
  const result = await pool.query<{ id: string }>("SELECT id FROM outbox WHERE published_at IS NULL ORDER BY id");
  return result.rows.map((row) => row.id);
}

// Removes every message from the test queue and returns them.
async function drainQueue(): Promise<amqp.GetMessage[]> {
  const channel = await openChannel();
  const messages: amqp.GetMessage[] = [];
  for (;;) {
    const message = await channel.get(topology.queue, { noAck: true });
    if (message === false) return messages;
    messages.push(message);
  }
}

beforeAll(async () => {
  pool = new pg.Pool({ connectionString: testDatabaseUrl() });
  connection = await amqp.connect(requiredEnv("RABBITMQ_URL"));
  const setup = await connection.createChannel();
  await assertTopology(setup, topology);
  await setup.close();
});

afterAll(async () => {
  const cleanup = await connection.createChannel();
  await cleanup.deleteQueue(topology.queue);
  await cleanup.deleteExchange(topology.exchange);
  await connection.close();
  await pool.end();
});

beforeEach(async () => {
  await pool.query("TRUNCATE outbox RESTART IDENTITY");
  await drainQueue();
});

afterEach(async () => {
  // Channels closed by the broker reject close(); that is expected in the failure test.
  await Promise.allSettled(channels.splice(0).map((channel) => channel.close()));
});

describe("publishBatch", () => {
  it("publishes pending outbox rows as persistent messages and marks them published", async () => {
    const ids = await insertOutbox(3);
    const payloads = (await pool.query<{ payload: unknown }>("SELECT payload FROM outbox ORDER BY id")).rows;

    const published = await publishBatch(pool, await openChannel(), { exchange: topology.exchange, batchSize: 10 });

    expect(published).toBe(3);
    expect(await pendingIds()).toEqual([]);
    const messages = await drainQueue();
    expect(messages.map((message) => JSON.parse(message.content.toString()))).toEqual(
      payloads.map((row) => row.payload),
    );
    expect(messages.map((message) => message.properties.messageId)).toEqual(ids);
    expect(messages.every((message) => message.properties.deliveryMode === 2)).toBe(true);
    expect(messages.every((message) => message.fields.routingKey === DELIVERY_REQUESTED)).toBe(true);
  });

  it("publishes at most batchSize rows, oldest first", async () => {
    const ids = await insertOutbox(5);

    const published = await publishBatch(pool, await openChannel(), { exchange: topology.exchange, batchSize: 2 });

    expect(published).toBe(2);
    expect(await pendingIds()).toEqual(ids.slice(2));
    expect((await drainQueue()).map((message) => message.properties.messageId)).toEqual(ids.slice(0, 2));
  });

  it("returns 0 when there is nothing to publish", async () => {
    const published = await publishBatch(pool, await openChannel(), { exchange: topology.exchange, batchSize: 10 });

    expect(published).toBe(0);
  });

  it("leaves rows pending when the broker does not confirm the messages", async () => {
    const ids = await insertOutbox(3);

    // RabbitMQ rejects a publish to a missing exchange by closing the channel, so the
    // confirms never arrive. This is a real broker failure, not a mock.
    const attempt = publishBatch(pool, await openChannel(), { exchange: `missing.${randomUUID()}`, batchSize: 10 });

    await expect(attempt).rejects.toThrow();
    expect(await pendingIds()).toEqual(ids);
  });

  it("publishes each row exactly once when two publishers run concurrently", async () => {
    const ids = await insertOutbox(40);
    const [first, second] = [await openChannel(), await openChannel()];
    const drain = async (channel: amqp.ConfirmChannel) => {
      while ((await publishBatch(pool, channel, { exchange: topology.exchange, batchSize: 5 })) > 0) {
        // keep publishing until the outbox is empty
      }
    };

    await Promise.all([drain(first), drain(second)]);

    expect(await pendingIds()).toEqual([]);
    const messageIds = (await drainQueue()).map((message) => message.properties.messageId as string);
    expect(messageIds.toSorted((a, b) => Number(a) - Number(b))).toEqual(ids);
  });
});
