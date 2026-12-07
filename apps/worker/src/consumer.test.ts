import { randomUUID } from "node:crypto";
import amqp from "amqplib";
import pg from "pg";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { requiredEnv } from "@event-dispatcher/shared/config";
import { testDatabaseUrl } from "@event-dispatcher/shared/db/test-database";
import { assertTopology, type Topology } from "@event-dispatcher/shared/topology";
import { startConsumer } from "./consumer.ts";
import { recordingLogger, resetDatabase, seedDelivery, startReceiver, type Receiver } from "./test-helpers.ts";

// Each run uses its own exchange and queue, so tests never touch the development queue.
const topology: Topology = { exchange: `test.deliveries.${randomUUID()}`, queue: `test.deliveries.${randomUUID()}` };

let pool: pg.Pool;
let connection: amqp.ChannelModel;
let channel: amqp.Channel;
let endpoint: Receiver;

function send(content: string): void {
  channel.sendToQueue(topology.queue, Buffer.from(content), { persistent: true });
}

// Closing the consumer's channel returns its unacked messages to the queue, so after this the
// queue holds exactly the messages that were never acked.
async function messagesLeftInQueue(): Promise<amqp.GetMessage[]> {
  await channel.close().catch(() => {});
  const inspect = await connection.createChannel();
  const messages: amqp.GetMessage[] = [];
  for (;;) {
    const message = await inspect.get(topology.queue, { noAck: true });
    if (message === false) break;
    messages.push(message);
  }
  await inspect.close();
  return messages;
}

function start(onFatal: (error: unknown) => void = () => {}) {
  const { entries, logger } = recordingLogger();
  const consumer = startConsumer({ pool, channel, queue: topology.queue, logger, timeoutMs: 200, prefetch: 10, onFatal });
  return { entries, consumer };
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
  await resetDatabase(pool);
  endpoint = await startReceiver();
  channel = await connection.createChannel();
  channel.on("error", () => {});
  await messagesLeftInQueue(); // start from an empty queue
  channel = await connection.createChannel();
  channel.on("error", () => {});
});

afterEach(async () => {
  await channel.close().catch(() => {});
  await endpoint.close();
});

describe("delivery consumer", () => {
  it("delivers the message and acks it only after the outcome is stored", async () => {
    const seeded = await seedDelivery(pool, endpoint.url);
    const { consumer } = start();

    send(JSON.stringify({ deliveryId: seeded.deliveryId }));

    await vi.waitFor(async () => {
      const result = await pool.query("SELECT status FROM deliveries WHERE id = $1", [seeded.deliveryId]);
      expect(result.rows[0]).toEqual({ status: "succeeded" });
    });
    await (await consumer).stop();
    expect(endpoint.requests).toHaveLength(1);
    expect(await messagesLeftInQueue()).toHaveLength(0);
  });

  it.each([
    ["malformed JSON", "{not json"],
    ["a missing deliveryId", JSON.stringify({ id: "x" })],
    ["a deliveryId that is not a UUID", JSON.stringify({ deliveryId: "42" })],
  ])("rejects a message with %s without requeueing it or calling anyone", async (_case, content) => {
    const { entries, consumer } = start();

    send(content);

    await vi.waitFor(() => expect(entries.some((entry) => entry.msg === "invalid message rejected")).toBe(true));
    await (await consumer).stop();
    expect(endpoint.requests).toHaveLength(0);
    expect(await messagesLeftInQueue()).toHaveLength(0);
  });

  it("leaves the message unacked when the outcome cannot be stored, so it is redelivered", async () => {
    const seeded = await seedDelivery(pool, endpoint.url);
    await pool.query(`
      CREATE FUNCTION fail_attempt_insert() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION 'simulated database failure'; END $$;
      CREATE TRIGGER fail_attempt_insert BEFORE INSERT ON delivery_attempts
      FOR EACH ROW EXECUTE FUNCTION fail_attempt_insert();
    `);
    try {
      const onFatal = vi.fn();
      start(onFatal);

      send(JSON.stringify({ deliveryId: seeded.deliveryId }));

      await vi.waitFor(() => expect(onFatal).toHaveBeenCalledTimes(1));
      expect(endpoint.requests).toHaveLength(1); // the POST happened, but its result was not stored
      const left = await messagesLeftInQueue();
      expect(left).toHaveLength(1);
      expect(left[0]?.fields.redelivered).toBe(true);
      const result = await pool.query("SELECT status, attempt_count FROM deliveries WHERE id = $1", [seeded.deliveryId]);
      expect(result.rows[0]).toEqual({ status: "pending", attempt_count: 0 });
    } finally {
      await pool.query("DROP TRIGGER fail_attempt_insert ON delivery_attempts; DROP FUNCTION fail_attempt_insert();");
    }
  });
});
