import pg from "pg";
import { Counter, Registry } from "prom-client";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { testDatabaseUrl } from "@event-dispatcher/shared/db/test-database";
import type { Logger, LogLevel } from "@event-dispatcher/shared/logger";
import { outboxMetrics, staleDeliveryCounter } from "./metrics.ts";

let pool: pg.Pool;

beforeAll(() => {
  pool = new pg.Pool({ connectionString: testDatabaseUrl() });
});

afterAll(async () => {
  await pool.end();
});

beforeEach(async () => {
  await pool.query("TRUNCATE outbox, result_outbox RESTART IDENTITY");
});

function recordingLogger() {
  const entries: { level: LogLevel; msg: string }[] = [];
  const record = (level: LogLevel) => (msg: string) => {
    entries.push({ level, msg });
  };
  const logger: Logger = { debug: record("debug"), info: record("info"), warn: record("warn"), error: record("error") };
  return { entries, logger };
}

function metricsFor(source: pg.Pool, logger: Logger = recordingLogger().logger): Registry {
  const registry = new Registry();
  outboxMetrics(registry, source, logger);
  return registry;
}

// The value of one series in the Prometheus text output, or undefined if it is absent.
async function metricValue(registry: Registry, series: string): Promise<number | undefined> {
  const line = (await registry.metrics()).split("\n").find((candidate) => candidate.startsWith(`${series} `));
  return line === undefined ? undefined : Number(line.slice(series.length + 1));
}

async function insertOutbox(ageSeconds: number, published = false): Promise<void> {
  await pool.query(
    `INSERT INTO outbox (routing_key, payload, created_at, published_at)
     VALUES ('deliveries.requested.0', '{}', now() - make_interval(secs => $1), CASE WHEN $2 THEN now() END)`,
    [ageSeconds, published],
  );
}

async function insertResultOutbox(ageSeconds: number): Promise<void> {
  await pool.query(
    `INSERT INTO result_outbox (topic, message_key, payload, created_at)
     VALUES ('delivery.results', 'k', '{}', now() - make_interval(secs => $1))`,
    [ageSeconds],
  );
}

describe("outbox metrics", () => {
  it("reports the pending rows of each outbox and the age of the oldest one", async () => {
    await insertOutbox(30);
    await insertOutbox(5);
    await insertOutbox(600, true); // published: not part of the backlog
    await insertResultOutbox(12);
    const registry = metricsFor(pool);

    expect(await metricValue(registry, 'outbox_pending_rows{table="outbox"}')).toBe(2);
    expect(await metricValue(registry, 'outbox_pending_rows{table="result_outbox"}')).toBe(1);
    const outboxAge = await metricValue(registry, 'outbox_oldest_pending_age_seconds{table="outbox"}');
    expect(outboxAge).toBeGreaterThanOrEqual(30);
    expect(outboxAge).toBeLessThan(40);
    const resultAge = await metricValue(registry, 'outbox_oldest_pending_age_seconds{table="result_outbox"}');
    expect(resultAge).toBeGreaterThanOrEqual(12);
    expect(resultAge).toBeLessThan(22);
  });

  it("reports zero rows and zero age when nothing is pending", async () => {
    await insertOutbox(600, true);
    const registry = metricsFor(pool);

    expect(await metricValue(registry, 'outbox_pending_rows{table="outbox"}')).toBe(0);
    expect(await metricValue(registry, 'outbox_oldest_pending_age_seconds{table="outbox"}')).toBe(0);
    expect(await metricValue(registry, 'outbox_pending_rows{table="result_outbox"}')).toBe(0);
  });

  it("reads the current backlog on every scrape", async () => {
    const registry = metricsFor(pool);
    expect(await metricValue(registry, 'outbox_pending_rows{table="outbox"}')).toBe(0);

    await insertOutbox(1);

    expect(await metricValue(registry, 'outbox_pending_rows{table="outbox"}')).toBe(1);
  });

  it("drops the last backlog, keeps the other metrics and logs a warning when Postgres becomes unreachable", async () => {
    await insertOutbox(30);
    const lost = new pg.Pool({ connectionString: testDatabaseUrl() });
    const { entries, logger } = recordingLogger();
    const registry = metricsFor(lost, logger);
    new Counter({ name: "other_total", help: "Other.", registers: [registry] });
    expect(await metricValue(registry, 'outbox_pending_rows{table="outbox"}')).toBe(1);

    await lost.end();
    const text = await registry.metrics();

    expect(text).toContain("other_total 0");
    expect(text).not.toContain("outbox_pending_rows{");
    expect(text).not.toContain("outbox_oldest_pending_age_seconds{");
    expect(entries).toContainEqual({ level: "warn", msg: "reading the outbox backlog for metrics failed" });
  });
});

describe("stale delivery metric", () => {
  it("starts at 0 and counts every delivery the sweep republished", async () => {
    const registry = new Registry();
    const requeued = staleDeliveryCounter(registry);
    expect(await metricValue(registry, "stale_deliveries_requeued_total")).toBe(0);

    requeued.inc(3);

    expect(await metricValue(registry, "stale_deliveries_requeued_total")).toBe(3);
  });
});
