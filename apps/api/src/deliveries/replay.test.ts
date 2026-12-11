import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { shardRoutingKey, tenantShard } from "@event-dispatcher/shared/messages";
import { createTenant, resetDatabase, startTestApi, type TestApi } from "../test-helpers.ts";

let api: TestApi;

beforeAll(async () => {
  api = await startTestApi();
});

afterAll(async () => {
  await api.close();
});

beforeEach(async () => {
  await resetDatabase(api.pool);
  api.logs.length = 0;
});

afterEach(async () => {
  await api.pool.query("DROP TRIGGER IF EXISTS slow_delivery_insert ON deliveries");
  await api.pool.query("DROP FUNCTION IF EXISTS slow_delivery_insert()");
});

// A delivery in the given status, with its tenant, endpoint and event.
async function seedDelivery(
  status: string,
  options: { endpointActive?: boolean } = {},
): Promise<{ tenantId: string; apiKey: string; eventId: string; endpointId: string; deliveryId: string }> {
  const tenant = await createTenant(api.pool, "shop");
  const endpoint = await api.pool.query<{ id: string }>(
    `INSERT INTO endpoints (tenant_id, url, secret, event_types, is_active)
     VALUES ($1, 'https://receiver.example/hook', 'whsec_test', '{order.paid}', $2) RETURNING id`,
    [tenant.id, options.endpointActive ?? true],
  );
  const event = await api.pool.query<{ id: string }>(
    "INSERT INTO events (tenant_id, type, payload) VALUES ($1, 'order.paid', '{\"orderId\": 1}') RETURNING id",
    [tenant.id],
  );
  const endpointId = endpoint.rows[0]?.id ?? "";
  const eventId = event.rows[0]?.id ?? "";
  const delivery = await api.pool.query<{ id: string }>(
    "INSERT INTO deliveries (event_id, endpoint_id, status, attempt_count) VALUES ($1, $2, $3, 6) RETURNING id",
    [eventId, endpointId, status],
  );
  return { tenantId: tenant.id, apiKey: tenant.apiKey, eventId, endpointId, deliveryId: delivery.rows[0]?.id ?? "" };
}

function replay(apiKey: string | undefined, deliveryId: string): Promise<Response> {
  return api.request(`/deliveries/${deliveryId}/replay`, { method: "POST", ...(apiKey ? { apiKey } : {}) });
}

async function deliveriesOf(eventId: string) {
  const result = await api.pool.query<{ id: string; status: string; attempt_count: number; replay_of: string | null }>(
    "SELECT id, status, attempt_count, replay_of FROM deliveries WHERE event_id = $1 ORDER BY created_at, id",
    [eventId],
  );
  return result.rows;
}

async function outboxRows() {
  const result = await api.pool.query<{ routing_key: string; payload: { deliveryId: string } }>(
    "SELECT routing_key, payload FROM outbox ORDER BY id",
  );
  return result.rows;
}

describe("POST /deliveries/:id/replay", () => {
  it("rejects a request without an API key", async () => {
    const { deliveryId } = await seedDelivery("dead");

    const response = await replay(undefined, deliveryId);

    expect(response.status).toBe(401);
    expect(await outboxRows()).toEqual([]);
  });

  it("creates a new pending delivery for a dead one and queues it on the tenant's shard", async () => {
    const seed = await seedDelivery("dead");

    const response = await replay(seed.apiKey, seed.deliveryId);

    expect(response.status).toBe(202);
    const body = (await response.json()) as { id: string };
    expect(body).toEqual({
      id: expect.any(String),
      eventId: seed.eventId,
      endpointId: seed.endpointId,
      replayOf: seed.deliveryId,
      status: "pending",
      attemptCount: 0,
      createdAt: expect.any(String),
    });
    expect(await deliveriesOf(seed.eventId)).toEqual([
      { id: seed.deliveryId, status: "dead", attempt_count: 6, replay_of: null },
      { id: body.id, status: "pending", attempt_count: 0, replay_of: seed.deliveryId },
    ]);
    expect(await outboxRows()).toEqual([
      { routing_key: shardRoutingKey(tenantShard(seed.tenantId)), payload: { deliveryId: body.id } },
    ]);
    expect(api.logs).toContainEqual({
      level: "info",
      msg: "delivery replay requested",
      context: { tenantId: seed.tenantId, eventId: seed.eventId, deliveryId: body.id, replayOf: seed.deliveryId },
    });
  });

  it("returns the existing replay instead of creating a second one", async () => {
    const seed = await seedDelivery("dead");
    const first = (await (await replay(seed.apiKey, seed.deliveryId)).json()) as { id: string };

    const response = await replay(seed.apiKey, seed.deliveryId);

    expect(response.status).toBe(200);
    expect(await response.json()).toMatchObject({ id: first.id, replayOf: seed.deliveryId });
    expect(await deliveriesOf(seed.eventId)).toHaveLength(2);
    expect(await outboxRows()).toHaveLength(1);
  });

  it("creates one replay when the same request arrives several times at once", async () => {
    const seed = await seedDelivery("dead");
    // Holds every insert for a moment, so the requests overlap inside their transactions.
    await api.pool.query(`
      CREATE FUNCTION slow_delivery_insert() RETURNS trigger LANGUAGE plpgsql AS
      $$ BEGIN PERFORM pg_sleep(0.3); RETURN NEW; END $$`);
    await api.pool.query(
      "CREATE TRIGGER slow_delivery_insert BEFORE INSERT ON deliveries FOR EACH ROW EXECUTE FUNCTION slow_delivery_insert()",
    );

    const responses = await Promise.all([1, 2, 3, 4].map(() => replay(seed.apiKey, seed.deliveryId)));

    expect(responses.map((response) => response.status).sort()).toEqual([200, 200, 200, 202]);
    const ids = await Promise.all(responses.map(async (response) => ((await response.json()) as { id: string }).id));
    expect(new Set(ids).size).toBe(1);
    expect(await deliveriesOf(seed.eventId)).toHaveLength(2);
    expect(await outboxRows()).toHaveLength(1);
  });

  it("writes nothing when the transaction fails at commit", async () => {
    const seed = await seedDelivery("dead");
    // A deferred trigger runs at COMMIT, after every statement succeeded: an outbox row written
    // outside the transaction would already be committed, orphaned, by then.
    await api.pool.query(`
      CREATE FUNCTION fail_at_commit() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION 'simulated commit failure'; END $$;
      CREATE CONSTRAINT TRIGGER fail_at_commit AFTER INSERT ON deliveries
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fail_at_commit();
    `);

    try {
      const response = await replay(seed.apiKey, seed.deliveryId);

      expect(response.status).toBe(500);
      expect(await deliveriesOf(seed.eventId)).toHaveLength(1);
      expect(await outboxRows()).toEqual([]);
    } finally {
      await api.pool.query("DROP TRIGGER fail_at_commit ON deliveries; DROP FUNCTION fail_at_commit();");
    }
  });

  it("replays a replay that also died", async () => {
    const seed = await seedDelivery("dead");
    const first = (await (await replay(seed.apiKey, seed.deliveryId)).json()) as { id: string };
    await api.pool.query("UPDATE deliveries SET status = 'dead', attempt_count = 6 WHERE id = $1", [first.id]);

    const response = await replay(seed.apiKey, first.id);

    expect(response.status).toBe(202);
    expect(await response.json()).toMatchObject({ replayOf: first.id, status: "pending" });
    expect(await deliveriesOf(seed.eventId)).toHaveLength(3);
  });

  it.each(["pending", "retrying", "succeeded"])("refuses to replay a %s delivery", async (status) => {
    const seed = await seedDelivery(status);

    const response = await replay(seed.apiKey, seed.deliveryId);

    expect(response.status).toBe(409);
    expect(await response.json()).toEqual({ error: "delivery_not_dead", status });
    expect(await deliveriesOf(seed.eventId)).toHaveLength(1);
    expect(await outboxRows()).toEqual([]);
  });

  it("refuses to replay to an inactive endpoint", async () => {
    const seed = await seedDelivery("dead", { endpointActive: false });

    const response = await replay(seed.apiKey, seed.deliveryId);

    expect(response.status).toBe(409);
    expect(await response.json()).toEqual({ error: "endpoint_inactive" });
    expect(await outboxRows()).toEqual([]);
  });

  it("answers 404 for another tenant's delivery", async () => {
    const seed = await seedDelivery("dead");
    const other = await createTenant(api.pool, "other");

    const response = await replay(other.apiKey, seed.deliveryId);

    expect(response.status).toBe(404);
    expect(await response.json()).toEqual({ error: "not_found" });
    expect(await deliveriesOf(seed.eventId)).toHaveLength(1);
  });

  it.each(["00000000-0000-4000-8000-000000000000", "not-a-uuid"])("answers 404 for the unknown id %s", async (id) => {
    const tenant = await createTenant(api.pool, "shop");

    const response = await replay(tenant.apiKey, id);

    expect(response.status).toBe(404);
  });
});
