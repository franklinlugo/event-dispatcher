import { randomUUID } from "node:crypto";
import type http from "node:http";
import amqp from "amqplib";
import pg from "pg";
import { Registry } from "prom-client";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { requiredEnv } from "@event-dispatcher/shared/config";
import { testDatabaseUrl } from "@event-dispatcher/shared/db/test-database";
import { shardRoutingKey } from "@event-dispatcher/shared/messages";
import { assertTopology, deleteTopology, deliveriesTopology, type Topology } from "@event-dispatcher/shared/topology";
import { startConsumer } from "./consumer.ts";
import { workerMetrics } from "./metrics.ts";
import { addDelivery, recordingLogger, resetDatabase, seedDelivery, startReceiver, type Receiver } from "./test-helpers.ts";

// Each run uses its own exchange and queues, so tests never touch the development broker state.
// Retry waits are milliseconds long so the full retry cycle runs inside one test.
const topology = deliveriesTopology(`test.deliveries.${randomUUID()}`, [50, 100], 2); // 3 attempts, 2 shards
const [shard0, shard1] = topology.shards as [string, string];

let pool: pg.Pool;
let connection: amqp.ChannelModel;
let channel: amqp.ConfirmChannel;
let endpoint: Receiver;

async function openChannel(): Promise<amqp.ConfirmChannel> {
  const opened = await connection.createConfirmChannel();
  opened.on("error", () => {});
  return opened;
}

function send(content: string, queue: string = shard0): void {
  channel.sendToQueue(queue, Buffer.from(content), { persistent: true });
}

// Removes and returns every message in a queue.
async function drain(queue: string): Promise<amqp.GetMessage[]> {
  const inspect = await connection.createChannel();
  const messages: amqp.GetMessage[] = [];
  for (;;) {
    const message = await inspect.get(queue, { noAck: true });
    if (message === false) break;
    messages.push(message);
  }
  await inspect.close();
  return messages;
}

// Closing the consumer's channel returns its unacked messages to the queue, so after this the
// main queue holds exactly the messages that were never acked or rejected.
async function closeConsumerChannel(): Promise<void> {
  await channel.close().catch(() => {});
}

function start(
  options: { onFatal?: (error: unknown) => void; topology?: Topology; random?: () => number; timeoutMs?: number } = {},
) {
  const { entries, logger } = recordingLogger();
  const registry = new Registry();
  const consumer = startConsumer({
    pool,
    channel,
    topology: options.topology ?? topology,
    logger,
    timeoutMs: options.timeoutMs ?? 200,
    prefetch: 10,
    random: options.random ?? Math.random,
    onFatal: options.onFatal ?? (() => {}),
    metrics: workerMetrics(registry),
  });
  return { entries, consumer, registry };
}

// The value of one series in the Prometheus text output, or undefined if it is absent.
async function metricValue(registry: Registry, series: string): Promise<number | undefined> {
  const line = (await registry.metrics()).split("\n").find((candidate) => candidate.startsWith(`${series} `));
  return line === undefined ? undefined : Number(line.slice(series.length + 1));
}

async function useReceiver(respond: (req: http.IncomingMessage, res: http.ServerResponse) => void): Promise<void> {
  await endpoint.close();
  endpoint = await startReceiver(respond);
}

async function deliveryState(id: string) {
  const delivery = await pool.query("SELECT status, attempt_count FROM deliveries WHERE id = $1", [id]);
  const attempts = await pool.query<{ status_code: number | null }>(
    "SELECT status_code FROM delivery_attempts WHERE delivery_id = $1 ORDER BY attempt_number",
    [id],
  );
  return { ...delivery.rows[0], statusCodes: attempts.rows.map((row) => row.status_code) };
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
  await resetDatabase(pool);
  for (const queue of [...topology.shards, topology.deadLetterQueue, ...topology.retries.map((tier) => tier.queue)]) {
    await drain(queue);
  }
  endpoint = await startReceiver();
  channel = await openChannel();
});

afterEach(async () => {
  await closeConsumerChannel();
  await endpoint.close();
});

describe("delivery consumer", () => {
  it("delivers the message and acks it only after the outcome is stored", async () => {
    const seeded = await seedDelivery(pool, endpoint.url);
    const { consumer } = start();

    send(JSON.stringify({ deliveryId: seeded.deliveryId }));

    await vi.waitFor(async () => expect(await deliveryState(seeded.deliveryId)).toMatchObject({ status: "succeeded" }));
    await (await consumer).stop();
    await closeConsumerChannel();
    expect(endpoint.requests).toHaveLength(1);
    expect(await drain(shard0)).toHaveLength(0);
  });

  it("retries a failed delivery through the retry queue, including 4xx responses", async () => {
    let calls = 0;
    await useReceiver((_req, res) => res.writeHead(++calls === 1 ? 404 : 200).end());
    const seeded = await seedDelivery(pool, endpoint.url);
    const { consumer } = start();

    send(JSON.stringify({ deliveryId: seeded.deliveryId }));

    await vi.waitFor(async () =>
      expect(await deliveryState(seeded.deliveryId)).toEqual({ status: "succeeded", attempt_count: 2, statusCodes: [404, 200] }),
    );
    await (await consumer).stop();
    await closeConsumerChannel();
    expect(await drain(shard0)).toHaveLength(0);
    expect(await drain(topology.deadLetterQueue)).toHaveLength(0);
  });

  it("parks a failed delivery in the retry queue of its tier with a jittered expiration", async () => {
    // Long waits so the message is still parked when the test looks at it.
    const slow = deliveriesTopology(`test.deliveries.${randomUUID()}`, [60_000, 120_000]);
    const setup = await connection.createChannel();
    await assertTopology(setup, slow);
    try {
      await useReceiver((_req, res) => res.writeHead(503).end());
      const seeded = await seedDelivery(pool, endpoint.url);
      const { consumer } = start({ topology: slow, random: () => 0 });

      channel.sendToQueue(slow.shards[1]!, Buffer.from(JSON.stringify({ deliveryId: seeded.deliveryId })));

      await vi.waitFor(async () => expect(await deliveryState(seeded.deliveryId)).toMatchObject({ attempt_count: 1 }));
      await (await consumer).stop();
      await vi.waitFor(async () => expect((await setup.checkQueue(slow.retries[0]!.queue)).messageCount).toBe(1));
      const [parked] = await drain(slow.retries[0]!.queue);
      expect(JSON.parse(parked!.content.toString())).toEqual({ deliveryId: seeded.deliveryId });
      expect(parked!.properties.expiration).toBe("48000"); // 60 s base, random() = 0 → 20% less
      // Parked with its shard's routing key, which the wait queue keeps when the message expires.
      expect(parked!.fields.routingKey).toBe(shardRoutingKey(1));
      expect(parked!.properties.deliveryMode).toBe(2); // persistent
      expect(await drain(slow.retries[1]!.queue)).toHaveLength(0);
    } finally {
      await deleteTopology(setup, slow);
      await setup.close();
    }
  });

  it("marks the delivery dead and moves the message to the DLQ after the last attempt", async () => {
    await useReceiver((_req, res) => res.writeHead(500).end());
    const seeded = await seedDelivery(pool, endpoint.url);
    const { consumer } = start();

    send(JSON.stringify({ deliveryId: seeded.deliveryId }));

    await vi.waitFor(async () =>
      expect(await deliveryState(seeded.deliveryId)).toEqual({ status: "dead", attempt_count: 3, statusCodes: [500, 500, 500] }),
    );
    await (await consumer).stop();
    await closeConsumerChannel();
    const dead = await drain(topology.deadLetterQueue);
    expect(dead).toHaveLength(1);
    expect(JSON.parse(dead[0]!.content.toString())).toEqual({ deliveryId: seeded.deliveryId });
    expect(dead[0]!.properties.headers?.["x-death"]?.[0]).toMatchObject({ reason: "rejected", queue: shard0 });
    expect(await drain(shard0)).toHaveLength(0);
    expect(endpoint.requests).toHaveLength(3);
  });

  it.each([
    ["malformed JSON", "{not json"],
    ["a missing deliveryId", JSON.stringify({ id: "x" })],
    ["a deliveryId that is not a UUID", JSON.stringify({ deliveryId: "42" })],
  ])("sends a message with %s straight to the DLQ without calling anyone", async (_case, content) => {
    const { entries, consumer } = start();

    send(content);

    await vi.waitFor(() => expect(entries.some((entry) => entry.msg === "invalid message rejected")).toBe(true));
    await (await consumer).stop();
    await closeConsumerChannel();
    expect(endpoint.requests).toHaveLength(0);
    expect(await drain(shard0)).toHaveLength(0);
    expect((await drain(topology.deadLetterQueue)).map((message) => message.content.toString())).toEqual([content]);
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
      start({ onFatal });

      send(JSON.stringify({ deliveryId: seeded.deliveryId }));

      await vi.waitFor(() => expect(onFatal).toHaveBeenCalledTimes(1));
      expect(endpoint.requests).toHaveLength(1); // the POST happened, but its result was not stored
      await closeConsumerChannel();
      const left = await drain(shard0);
      expect(left).toHaveLength(1);
      expect(left[0]?.fields.redelivered).toBe(true);
      expect(await deliveryState(seeded.deliveryId)).toEqual({ status: "pending", attempt_count: 0, statusCodes: [] });
    } finally {
      await pool.query("DROP TRIGGER fail_attempt_insert ON delivery_attempts; DROP FUNCTION fail_attempt_insert();");
    }
  });

  it("returns a retried message to the shard it came from", async () => {
    let calls = 0;
    await useReceiver((_req, res) => res.writeHead(++calls === 1 ? 500 : 200).end());
    const seeded = await seedDelivery(pool, endpoint.url);
    const { entries, consumer } = start();

    send(JSON.stringify({ deliveryId: seeded.deliveryId }), shard1);

    await vi.waitFor(async () =>
      expect(await deliveryState(seeded.deliveryId)).toEqual({ status: "succeeded", attempt_count: 2, statusCodes: [500, 200] }),
    );
    await (await consumer).stop();
    const attempts = entries.filter((entry) => entry.context["deliveryId"] === seeded.deliveryId && "attempt" in entry.context);
    expect(attempts.map((entry) => [entry.context["attempt"], entry.context["shard"]])).toEqual([
      [1, 1],
      [2, 1],
    ]);
  });

  // The noisy neighbor: tenant A has a backlog on shard 0 behind a slow endpoint (300 ms per
  // response). Tenant B's single event is on shard 1. Shard 1 has its own prefetch slots, so B is
  // delivered before even the first of A's responses arrives: no attempt of A is recorded yet.
  // On a shared queue B would sit behind A's backlog and A would have attempts recorded first.
  it("delivers another shard's message while one shard has a backlog", async () => {
    const slow = await startReceiver((_req, res) => setTimeout(() => res.writeHead(200).end(), 300));
    try {
      const first = await seedDelivery(pool, slow.url);
      const backlog = [first, ...(await Promise.all(Array.from({ length: 29 }, () => addDelivery(pool, first))))];
      const quiet = await seedDelivery(pool, endpoint.url);
      for (const delivery of backlog) send(JSON.stringify({ deliveryId: delivery.deliveryId }), shard0);
      send(JSON.stringify({ deliveryId: quiet.deliveryId }), shard1);

      // A timeout well above the slow endpoint's delay: A's deliveries succeed, they never time out.
      const { consumer } = start({ timeoutMs: 5000 });

      await vi.waitFor(async () => expect(await deliveryState(quiet.deliveryId)).toMatchObject({ status: "succeeded" }));
      const attemptsOfA = await pool.query<{ count: string }>(
        "SELECT count(*) FROM delivery_attempts WHERE delivery_id = ANY($1)",
        [backlog.map((delivery) => delivery.deliveryId)],
      );
      expect(Number(attemptsOfA.rows[0]?.count)).toBe(0);
      await (await consumer).stop();
      // Sanity check that A's endpoint works: its deliveries do succeed, they just come later.
      await vi.waitFor(async () => expect(await deliveryState(first.deliveryId)).toMatchObject({ status: "succeeded" }));
    } finally {
      await slow.close();
    }
  });

  describe("metrics", () => {
    it("counts a successful attempt and records how long its request took", async () => {
      const seeded = await seedDelivery(pool, endpoint.url);
      const { consumer, registry } = start();

      send(JSON.stringify({ deliveryId: seeded.deliveryId }));

      await vi.waitFor(async () => expect(await deliveryState(seeded.deliveryId)).toMatchObject({ status: "succeeded" }));
      await (await consumer).stop();
      expect(await metricValue(registry, 'webhook_attempts_total{result="succeeded"}')).toBe(1);
      expect(await metricValue(registry, 'webhook_request_duration_seconds_count{result="succeeded"}')).toBe(1);
      expect(await metricValue(registry, "deliveries_dead_total")).toBe(0);
    });

    it("counts every failed attempt and the delivery that goes dead", async () => {
      await useReceiver((_req, res) => res.writeHead(500).end());
      const seeded = await seedDelivery(pool, endpoint.url);
      const { consumer, registry } = start();

      send(JSON.stringify({ deliveryId: seeded.deliveryId }));

      await vi.waitFor(async () => expect(await deliveryState(seeded.deliveryId)).toMatchObject({ status: "dead" }));
      await (await consumer).stop();
      expect(await metricValue(registry, 'webhook_attempts_total{result="failed"}')).toBe(3);
      expect(await metricValue(registry, 'webhook_request_duration_seconds_count{result="failed"}')).toBe(3);
      expect(await metricValue(registry, "deliveries_dead_total")).toBe(1);
    });

    it("counts attempts blocked by an open circuit apart, without a request duration", async () => {
      const seeded = await seedDelivery(pool, endpoint.url);
      await pool.query("UPDATE endpoints SET circuit_open_until = now() + interval '1 hour' WHERE id = $1", [seeded.endpointId]);
      const { consumer, registry } = start();

      send(JSON.stringify({ deliveryId: seeded.deliveryId }));

      await vi.waitFor(async () => expect(await deliveryState(seeded.deliveryId)).toMatchObject({ status: "dead" }));
      await (await consumer).stop();
      expect(endpoint.requests).toHaveLength(0);
      expect(await metricValue(registry, 'webhook_attempts_total{result="circuit_open"}')).toBe(3);
      expect(await metricValue(registry, 'webhook_request_duration_seconds_count{result="circuit_open"}')).toBeUndefined();
      expect(await metricValue(registry, "deliveries_dead_total")).toBe(1);
    });

    it("counts nothing for a delivery it skips", async () => {
      const seeded = await seedDelivery(pool, endpoint.url);
      await pool.query("UPDATE deliveries SET status = 'succeeded' WHERE id = $1", [seeded.deliveryId]);
      const { entries, consumer, registry } = start();

      send(JSON.stringify({ deliveryId: seeded.deliveryId }));

      await vi.waitFor(() => expect(entries.some((entry) => entry.msg === "delivery skipped")).toBe(true));
      await (await consumer).stop();
      for (const result of ["succeeded", "failed", "circuit_open"]) {
        expect(await metricValue(registry, `webhook_attempts_total{result="${result}"}`)).toBe(0);
      }
    });
  });
});
