import { randomUUID } from "node:crypto";
import amqp from "amqplib";
import pg from "pg";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { requiredEnv } from "@event-dispatcher/shared/config";
import { testDatabaseUrl } from "@event-dispatcher/shared/db/test-database";
import { DELIVERY_REQUESTED, shardRoutingKey } from "@event-dispatcher/shared/messages";
import { publishBatch } from "./publish-batch.ts";
import { assertTopology, deleteTopology, deliveriesTopology } from "@event-dispatcher/shared/topology";

// Each run uses its own exchange and queue, so tests never touch the development queue.
const topology = deliveriesTopology(`test.deliveries.${randomUUID()}`, []);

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

async function insertOutbox(count: number, routingKey = shardRoutingKey(0)): Promise<string[]> {
  const result = await pool.query<{ id: string }>(
    `INSERT INTO outbox (routing_key, payload)
     SELECT $1, jsonb_build_object('deliveryId', gen_random_uuid())
     FROM generate_series(1, $2::int)
     RETURNING id`,
    [routingKey, count],
  );
  return result.rows.map((row) => row.id);
}

async function pendingIds(): Promise<string[]> {
  const result = await pool.query<{ id: string }>("SELECT id FROM outbox WHERE published_at IS NULL ORDER BY id");
  return result.rows.map((row) => row.id);
}

// Removes every message from a shard queue (shard 0 by default) and returns them.
async function drainQueue(queue = topology.shards[0]!): Promise<amqp.GetMessage[]> {
  const channel = await openChannel();
  const messages: amqp.GetMessage[] = [];
  for (;;) {
    const message = await channel.get(queue, { noAck: true });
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
  await deleteTopology(cleanup, topology);
  await connection.close();
  await pool.end();
});

beforeEach(async () => {
  await pool.query("TRUNCATE outbox RESTART IDENTITY");
  for (const shard of topology.shards) await drainQueue(shard);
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
    expect(messages.every((message) => message.fields.routingKey === shardRoutingKey(0))).toBe(true);
  });

  it("routes each shard's routing key to that shard's queue", async () => {
    const [toShard1] = await insertOutbox(1, shardRoutingKey(1));
    const [toShard2] = await insertOutbox(1, shardRoutingKey(2));

    await publishBatch(pool, await openChannel(), { exchange: topology.exchange, batchSize: 10 });

    expect((await drainQueue(topology.shards[1])).map((message) => message.properties.messageId)).toEqual([toShard1]);
    expect((await drainQueue(topology.shards[2])).map((message) => message.properties.messageId)).toEqual([toShard2]);
    expect(await drainQueue(topology.shards[0])).toEqual([]);
  });

  // Outbox rows written before sharding carry the bare key. RabbitMQ confirms a message that
  // matches no queue and drops it, so without this binding they would be lost silently.
  it("still delivers rows with the pre-sharding routing key, through shard 0", async () => {
    const [legacy] = await insertOutbox(1, DELIVERY_REQUESTED);

    await publishBatch(pool, await openChannel(), { exchange: topology.exchange, batchSize: 10 });

    expect((await drainQueue()).map((message) => message.properties.messageId)).toEqual([legacy]);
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
