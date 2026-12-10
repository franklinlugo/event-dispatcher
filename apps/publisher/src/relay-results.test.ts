import { randomUUID } from "node:crypto";
import type { KafkaJS } from "@confluentinc/kafka-javascript";
import pg from "pg";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { requiredEnv } from "@event-dispatcher/shared/config";
import { testDatabaseUrl } from "@event-dispatcher/shared/db/test-database";
import { ensureTopic, kafkaClient } from "@event-dispatcher/shared/kafka";
import { relayResults, resultProducer } from "./relay-results.ts";

// Each run uses its own topic, so tests never touch the development topics.
const topic = `test.results.${randomUUID()}`;
const kafka = kafkaClient(requiredEnv("KAFKA_BROKERS"), "publisher-test");

let pool: pg.Pool;
let admin: KafkaJS.Admin;
let producer: KafkaJS.Producer;

async function insertResults(rows: { topic?: string; key: string; payload: object }[]): Promise<string[]> {
  const ids: string[] = [];
  for (const row of rows) {
    const result = await pool.query<{ id: string }>(
      "INSERT INTO result_outbox (topic, message_key, payload) VALUES ($1, $2, $3) RETURNING id",
      [row.topic ?? topic, row.key, row.payload],
    );
    ids.push(result.rows[0]!.id); // INSERT ... RETURNING always returns the row
  }
  return ids;
}

async function pendingIds(): Promise<string[]> {
  const result = await pool.query<{ id: string }>("SELECT id FROM result_outbox WHERE published_at IS NULL ORDER BY id");
  return result.rows.map((row) => row.id);
}

// Reads the whole topic with a new consumer group until `count` messages arrived.
async function consume(count: number): Promise<{ key: string; value: unknown; partition: number }[]> {
  const consumer = kafka.consumer({ kafkaJS: { groupId: `test.${randomUUID()}`, fromBeginning: true } });
  await consumer.connect();
  await consumer.subscribe({ topics: [topic] });
  const received: { key: string; value: unknown; partition: number }[] = [];
  try {
    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`Only ${received.length} of ${count} messages within 20s`)), 20_000);
      void consumer.run({
        eachMessage: async ({ message, partition }) => {
          received.push({
            key: message.key?.toString() ?? "",
            value: JSON.parse(message.value?.toString() ?? "null"),
            partition,
          });
          if (received.length === count) {
            clearTimeout(timer);
            resolve();
          }
        },
      });
    });
  } finally {
    await consumer.disconnect();
  }
  return received;
}

beforeAll(async () => {
  pool = new pg.Pool({ connectionString: testDatabaseUrl() });
  admin = kafka.admin();
  await admin.connect();
  await ensureTopic(admin, topic, 2);
  // A short message timeout, so a send to a missing topic fails in seconds instead of minutes.
  producer = resultProducer(kafka, { messageTimeoutMs: 2000 });
  await producer.connect();
});

afterAll(async () => {
  await producer.disconnect();
  await admin.deleteTopics({ topics: [topic] });
  await admin.disconnect();
  await pool.end();
});

beforeEach(async () => {
  await pool.query("TRUNCATE result_outbox RESTART IDENTITY");
});

describe("relayResults", () => {
  it("publishes pending results to their topic, keyed, in order, and marks them published", async () => {
    await insertResults([
      { key: "tenant-a", payload: { resultId: "d1:1" } },
      { key: "tenant-a", payload: { resultId: "d1:2" } },
      { key: "tenant-a", payload: { resultId: "d1:3" } },
    ]);

    expect(await relayResults(pool, producer, { batchSize: 10 })).toBe(3);

    const received = await consume(3);
    expect(received.map(({ key, value }) => ({ key, value }))).toEqual([
      { key: "tenant-a", value: { resultId: "d1:1" } },
      { key: "tenant-a", value: { resultId: "d1:2" } },
      { key: "tenant-a", value: { resultId: "d1:3" } },
    ]);
    expect(new Set(received.map((message) => message.partition)).size).toBe(1); // one key, one partition
    expect(await pendingIds()).toEqual([]);
  }, 30_000);

  it("publishes at most one batch and leaves the rest pending", async () => {
    const ids = await insertResults([
      { key: "tenant-a", payload: { resultId: "d1:1" } },
      { key: "tenant-a", payload: { resultId: "d1:2" } },
      { key: "tenant-a", payload: { resultId: "d1:3" } },
    ]);

    expect(await relayResults(pool, producer, { batchSize: 2 })).toBe(2);

    expect(await pendingIds()).toEqual([ids[2]]);
  });

  it("returns 0 when nothing is pending", async () => {
    expect(await relayResults(pool, producer, { batchSize: 10 })).toBe(0);
  });

  it("keeps every row of the batch pending when Kafka does not accept the messages", async () => {
    const ids = await insertResults([
      { key: "tenant-a", payload: { resultId: "d1:1" } },
      { topic: `test.missing.${randomUUID()}`, key: "tenant-a", payload: { resultId: "d1:2" } },
    ]);

    await expect(relayResults(pool, producer, { batchSize: 10 })).rejects.toThrow();

    expect(await pendingIds()).toEqual(ids);
  }, 30_000);
});
