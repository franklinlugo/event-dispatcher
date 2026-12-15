import { randomUUID } from "node:crypto";
import pg from "pg";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { testDatabaseUrl } from "@event-dispatcher/shared/db/test-database";
import { shardRoutingKey, tenantShard } from "@event-dispatcher/shared/messages";
import { sweepStaleDeliveries } from "./sweep-stale-deliveries.ts";

const NOW = new Date("2026-12-15T12:00:00Z");
const GRACE_MS = 5_000;
// The first retry waits 10 s plus up to 20% jitter, so 12 s at most.
const RETRY_DELAYS_MS = [10_000, 60_000];
const options = { now: NOW, graceMs: GRACE_MS, retryDelaysMs: RETRY_DELAYS_MS, batchSize: 100 };

let pool: pg.Pool;

beforeAll(() => {
  pool = new pg.Pool({ connectionString: testDatabaseUrl() });
});

afterAll(async () => {
  await pool.end();
});

beforeEach(async () => {
  await pool.query("TRUNCATE delivery_attempts, deliveries, events, endpoints, tenants, outbox, result_outbox RESTART IDENTITY CASCADE");
});

interface Seeded {
  deliveryId: string;
  tenantId: string;
}

// A delivery last touched `ageMs` before NOW, with the given status and attempt count.
async function seedDelivery(
  ageMs: number,
  state: { status?: string; attemptCount?: number } = {},
): Promise<Seeded> {
  const tenant = await pool.query<{ id: string }>(
    "INSERT INTO tenants (name, api_key_hash) VALUES ('shop', $1) RETURNING id",
    [randomUUID()],
  );
  const tenantId = tenant.rows[0]!.id; // INSERT ... RETURNING always returns the row
  const endpoint = await pool.query<{ id: string }>(
    "INSERT INTO endpoints (tenant_id, url, secret, event_types) VALUES ($1, 'http://localhost:1/hook', 's', '{order.paid}') RETURNING id",
    [tenantId],
  );
  const event = await pool.query<{ id: string }>(
    "INSERT INTO events (tenant_id, type, payload) VALUES ($1, 'order.paid', '{}') RETURNING id",
    [tenantId],
  );
  const delivery = await pool.query<{ id: string }>(
    `INSERT INTO deliveries (event_id, endpoint_id, status, attempt_count, updated_at)
     VALUES ($1, $2, $3, $4, $5::timestamptz - make_interval(secs => $6 / 1000.0))
     RETURNING id`,
    [event.rows[0]!.id, endpoint.rows[0]!.id, state.status ?? "pending", state.attemptCount ?? 0, NOW, ageMs],
  );
  return { deliveryId: delivery.rows[0]!.id, tenantId };
}

async function outboxRows(): Promise<{ routing_key: string; payload: unknown; published_at: Date | null }[]> {
  const { rows } = await pool.query<{ routing_key: string; payload: unknown; published_at: Date | null }>(
    "SELECT routing_key, payload, published_at FROM outbox ORDER BY id",
  );
  return rows;
}

describe("sweepStaleDeliveries", () => {
  it("republishes a pending delivery whose message never reached a worker", async () => {
    const { deliveryId, tenantId } = await seedDelivery(GRACE_MS + 1_000);

    const swept = await sweepStaleDeliveries(pool, options);

    expect(swept).toEqual([{ deliveryId, status: "pending", attemptCount: 0 }]);
    expect(await outboxRows()).toEqual([
      { routing_key: shardRoutingKey(tenantShard(tenantId)), payload: { deliveryId }, published_at: null },
    ]);
    const { rows } = await pool.query<{ updated_at: Date }>("SELECT updated_at FROM deliveries WHERE id = $1", [deliveryId]);
    expect(rows[0]!.updated_at).toEqual(NOW);
  });

  it("leaves a pending delivery alone while its outbox row is still unpublished", async () => {
    const { deliveryId } = await seedDelivery(60_000);
    await pool.query("INSERT INTO outbox (routing_key, payload) VALUES ('delivery.requested.0', $1)", [{ deliveryId }]);

    expect(await sweepStaleDeliveries(pool, options)).toEqual([]);
    expect(await outboxRows()).toHaveLength(1);
  });

  it("gives a pending delivery the grace period before calling it stale", async () => {
    await seedDelivery(GRACE_MS - 1_000);

    expect(await sweepStaleDeliveries(pool, options)).toEqual([]);
    expect(await outboxRows()).toEqual([]);
  });

  it("waits for a retrying delivery's whole retry delay, jitter included, plus the grace", async () => {
    // After attempt 1 the message waits up to 12 s in the first wait queue.
    const waiting = await seedDelivery(12_000 + GRACE_MS - 1_000, { status: "retrying", attemptCount: 1 });
    const lost = await seedDelivery(12_000 + GRACE_MS + 1_000, { status: "retrying", attemptCount: 1 });
    // After attempt 2 it waits up to 72 s, so the same age is not stale yet.
    await seedDelivery(12_000 + GRACE_MS + 1_000, { status: "retrying", attemptCount: 2 });

    const swept = await sweepStaleDeliveries(pool, options);

    expect(swept).toEqual([{ deliveryId: lost.deliveryId, status: "retrying", attemptCount: 1 }]);
    expect(swept.map((s) => s.deliveryId)).not.toContain(waiting.deliveryId);
  });

  it("never republishes a finished delivery", async () => {
    await seedDelivery(3_600_000, { status: "succeeded", attemptCount: 1 });
    await seedDelivery(3_600_000, { status: "dead", attemptCount: 3 });

    expect(await sweepStaleDeliveries(pool, options)).toEqual([]);
    expect(await outboxRows()).toEqual([]);
  });

  it("republishes a stale delivery at most once per grace period", async () => {
    const { deliveryId } = await seedDelivery(GRACE_MS + 1_000);
    await sweepStaleDeliveries(pool, options);
    await pool.query("UPDATE outbox SET published_at = $1", [NOW]); // the publisher sent it, and it was lost again

    expect(await sweepStaleDeliveries(pool, { ...options, now: new Date(NOW.getTime() + GRACE_MS - 1_000) })).toEqual([]);
    const later = await sweepStaleDeliveries(pool, { ...options, now: new Date(NOW.getTime() + GRACE_MS + 1_000) });
    expect(later.map((s) => s.deliveryId)).toEqual([deliveryId]);
    expect(await outboxRows()).toHaveLength(2);
  });

  it("sweeps at most one batch per call", async () => {
    await seedDelivery(GRACE_MS + 1_000);
    await seedDelivery(GRACE_MS + 1_000);

    expect(await sweepStaleDeliveries(pool, { ...options, batchSize: 1 })).toHaveLength(1);
    expect(await outboxRows()).toHaveLength(1);
  });
});
