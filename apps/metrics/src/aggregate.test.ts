import pg from "pg";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { testDatabaseUrl } from "@event-dispatcher/shared/db/test-database";
import { applyResult } from "./aggregate.ts";
import { hourlyRows, resetMetrics, result } from "./test-helpers.ts";

let pool: pg.Pool;
const tenantId = "11111111-1111-4111-8111-111111111111";
const endpointId = "22222222-2222-4222-8222-222222222222";

beforeAll(() => {
  pool = new pg.Pool({ connectionString: testDatabaseUrl() });
});

afterAll(async () => {
  await pool.end();
});

beforeEach(async () => {
  await resetMetrics(pool);
});

describe("applyResult", () => {
  it("adds each result to its endpoint's hour (UTC)", async () => {
    await applyResult(pool, result({ durationMs: 100, attemptedAt: "2026-12-09T10:15:00.000Z" }));
    await applyResult(
      pool,
      result({ succeeded: false, statusCode: 500, error: "HTTP 500", durationMs: 300, deliveryStatus: "dead", attemptedAt: "2026-12-09T10:59:59.999Z" }),
    );
    await applyResult(pool, result({ durationMs: 50, attemptedAt: "2026-12-09T11:00:00.000Z" }));

    expect(await hourlyRows(pool)).toEqual([
      {
        tenant_id: tenantId,
        endpoint_id: endpointId,
        hour: new Date("2026-12-09T10:00:00.000Z"),
        attempts: 2,
        succeeded: 1,
        failed: 1,
        deliveries_dead: 1,
        total_duration_ms: 400,
      },
      {
        tenant_id: tenantId,
        endpoint_id: endpointId,
        hour: new Date("2026-12-09T11:00:00.000Z"),
        attempts: 1,
        succeeded: 1,
        failed: 0,
        deliveries_dead: 0,
        total_duration_ms: 50,
      },
    ]);
  });

  it("counts a retrying failure as failed but not dead", async () => {
    await applyResult(pool, result({ succeeded: false, statusCode: null, error: "timeout", deliveryStatus: "retrying" }));

    expect(await hourlyRows(pool)).toMatchObject([{ attempts: 1, succeeded: 0, failed: 1, deliveries_dead: 0 }]);
  });

  it("keeps endpoints apart", async () => {
    const otherEndpoint = "33333333-3333-4333-8333-333333333333";
    await applyResult(pool, result());
    await applyResult(pool, result({ endpointId: otherEndpoint }));

    expect((await hourlyRows(pool)).map((row) => [row.endpoint_id, row.attempts])).toEqual([
      [endpointId, 1],
      [otherEndpoint, 1],
    ]);
  });

  it("counts a duplicate result once", async () => {
    const message = result();

    expect(await applyResult(pool, message)).toBe("applied");
    expect(await applyResult(pool, message)).toBe("duplicate");

    expect(await hourlyRows(pool)).toMatchObject([{ attempts: 1, succeeded: 1 }]);
  });

  it("counts a result once when two consumers apply it at the same time", async () => {
    const message = result();
    // A slow claim keeps both transactions open at once, so both run their check before either
    // commits. Without it the race almost never happens and a check-then-insert would pass too.
    await pool.query(`
      CREATE FUNCTION slow_claim() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN PERFORM pg_sleep(0.3); RETURN NEW; END $$;
      CREATE TRIGGER slow_claim BEFORE INSERT ON metrics_processed_results
      FOR EACH ROW EXECUTE FUNCTION slow_claim();
    `);
    let outcomes: string[];
    try {
      outcomes = await Promise.all([applyResult(pool, message), applyResult(pool, message)]);
    } finally {
      await pool.query("DROP TRIGGER slow_claim ON metrics_processed_results; DROP FUNCTION slow_claim();");
    }

    expect(outcomes.sort()).toEqual(["applied", "duplicate"]);
    expect(await hourlyRows(pool)).toMatchObject([{ attempts: 1 }]);
  });

  it("does not mark the result processed when its counters cannot be stored", async () => {
    const message = result();
    await pool.query(`
      CREATE FUNCTION fail_metrics() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION 'metrics unavailable'; END $$;
      CREATE TRIGGER fail_metrics BEFORE INSERT ON endpoint_metrics_hourly
      FOR EACH ROW EXECUTE FUNCTION fail_metrics();
    `);
    try {
      await expect(applyResult(pool, message)).rejects.toThrow("metrics unavailable");
    } finally {
      await pool.query("DROP TRIGGER fail_metrics ON endpoint_metrics_hourly; DROP FUNCTION fail_metrics();");
    }

    // The retry after the failure is counted, not dropped as a duplicate.
    expect(await applyResult(pool, message)).toBe("applied");
    expect(await hourlyRows(pool)).toMatchObject([{ attempts: 1 }]);
  });
});
