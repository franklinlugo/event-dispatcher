import { randomUUID } from "node:crypto";
import type { KafkaJS } from "@confluentinc/kafka-javascript";
import pg from "pg";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { requiredEnv } from "@event-dispatcher/shared/config";
import { testDatabaseUrl } from "@event-dispatcher/shared/db/test-database";
import { ensureTopic, kafkaClient } from "@event-dispatcher/shared/kafka";
import type { Logger } from "@event-dispatcher/shared/logger";
import { startMetricsConsumer } from "./consumer.ts";
import { hourlyRows, resetMetrics, result, waitFor } from "./test-helpers.ts";

const kafka = kafkaClient(requiredEnv("KAFKA_BROKERS"), "metrics-test");
const silent: Logger = { debug() {}, info() {}, warn() {}, error() {} };

let pool: pg.Pool;
let admin: KafkaJS.Admin;
let producer: KafkaJS.Producer;
let topic: string;
let groupId: string;
const consumers: { stop(): Promise<void> }[] = [];

async function produce(values: (object | string)[]): Promise<void> {
  await producer.send({
    topic,
    messages: values.map((value) => ({
      key: "11111111-1111-4111-8111-111111111111",
      value: typeof value === "string" ? value : JSON.stringify(value),
    })),
  });
}

async function start(logger: Logger = silent) {
  const consumer = await startMetricsConsumer({ kafka, pool, logger, topic, groupId });
  consumers.push(consumer);
  return consumer;
}

// The group's committed offset in each partition (the next offset it will read), summed.
async function committedOffsets(): Promise<number> {
  const [offsets] = await admin.fetchOffsets({ groupId, topics: [topic] });
  return (offsets?.partitions ?? []).reduce((sum, { offset }) => sum + Math.max(Number(offset), 0), 0);
}

async function attemptsCounted(): Promise<number> {
  return (await hourlyRows(pool)).reduce((sum, row) => sum + row.attempts, 0);
}

beforeAll(async () => {
  pool = new pg.Pool({ connectionString: testDatabaseUrl() });
  admin = kafka.admin();
  await admin.connect();
  producer = kafka.producer();
  await producer.connect();
});

afterAll(async () => {
  await producer.disconnect();
  await admin.disconnect();
  await pool.end();
});

beforeEach(async () => {
  await resetMetrics(pool);
  // A fresh topic and group per test: every test reads from offset 0 with nothing committed.
  topic = `test.metrics.${randomUUID()}`;
  groupId = `test.metrics.${randomUUID()}`;
  await ensureTopic(admin, topic, 1);
});

afterEach(async () => {
  await Promise.all(consumers.splice(0).map((consumer) => consumer.stop()));
  await admin.deleteTopics({ topics: [topic] });
});

describe("startMetricsConsumer", () => {
  it("aggregates the results in the topic and commits their offsets", async () => {
    await produce([result(), result({ succeeded: false, statusCode: 500, error: "HTTP 500", deliveryStatus: "retrying" })]);

    await start();

    await waitFor("both results counted", async () => (await attemptsCounted()) === 2);
    expect(await hourlyRows(pool)).toMatchObject([{ attempts: 2, succeeded: 1, failed: 1 }]);
    await waitFor("offsets committed", async () => (await committedOffsets()) === 2);
  }, 30_000);

  it("counts a duplicate message once", async () => {
    const message = result();
    await produce([message, message]);

    await start();

    await waitFor("both messages read", async () => (await committedOffsets()) === 2);
    expect(await attemptsCounted()).toBe(1);
  }, 30_000);

  it("skips an invalid message, logs it, and keeps consuming", async () => {
    const warnings: string[] = [];
    await produce(["{not json", result()]);

    await start({ ...silent, warn: (msg) => warnings.push(msg) });

    await waitFor("valid result counted", async () => (await attemptsCounted()) === 1);
    await waitFor("both offsets committed", async () => (await committedOffsets()) === 2);
    expect(warnings).toEqual(["invalid result message skipped"]);
  }, 30_000);

  it("does not commit a message that failed, and counts it once the failure is gone", async () => {
    await pool.query(`
      CREATE FUNCTION fail_metrics() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION 'metrics unavailable'; END $$;
      CREATE TRIGGER fail_metrics BEFORE INSERT ON endpoint_metrics_hourly
      FOR EACH ROW EXECUTE FUNCTION fail_metrics();
    `);
    const errors: string[] = [];
    try {
      await produce([result()]);
      await start({ ...silent, error: (msg) => errors.push(msg) });
      await waitFor("the failure", async () => errors.length > 0);
      expect(await committedOffsets()).toBe(0);
    } finally {
      await pool.query("DROP TRIGGER fail_metrics ON endpoint_metrics_hourly; DROP FUNCTION fail_metrics();");
    }

    await waitFor("result counted after the failure", async () => (await attemptsCounted()) === 1);
    await waitFor("offset committed", async () => (await committedOffsets()) === 1);
  }, 30_000);

  it("resumes after its committed offset when restarted", async () => {
    await produce([result()]);
    const first = await start();
    await waitFor("first result committed", async () => (await committedOffsets()) === 1);
    await first.stop();
    consumers.splice(consumers.indexOf(first), 1);
    await resetMetrics(pool); // forget the dedupe claims: a re-read would now be counted again

    await produce([result()]);
    await start();

    await waitFor("second result committed", async () => (await committedOffsets()) === 2);
    expect(await attemptsCounted()).toBe(1);
  }, 40_000);
});
