import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { shardRoutingKey, tenantShard } from "@event-dispatcher/shared/messages";
import { countRows, createTenant, resetDatabase, startTestApi, type TestApi } from "../test-helpers.ts";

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

async function createEndpoint(
  tenantId: string,
  eventTypes: string[],
  options: { isActive?: boolean } = {},
): Promise<string> {
  const result = await api.pool.query<{ id: string }>(
    `INSERT INTO endpoints (tenant_id, url, secret, event_types, is_active)
     VALUES ($1, 'https://receiver.example/hook', 'whsec_test', $2, $3) RETURNING id`,
    [tenantId, eventTypes, options.isActive ?? true],
  );
  return result.rows[0]?.id ?? "";
}

const orderPaid = { type: "order.paid", payload: { orderId: 987, amount: 15000 } };

describe("POST /events", () => {
  it("rejects a request without an API key", async () => {
    const response = await api.request("/events", { method: "POST", body: orderPaid });

    expect(response.status).toBe(401);
    expect(await countRows(api.pool, "events")).toBe(0);
  });

  it("stores the event, one delivery and one outbox message per subscribed endpoint", async () => {
    const tenant = await createTenant(api.pool, "shop");
    const billing = await createEndpoint(tenant.id, ["order.paid"]);
    const shipping = await createEndpoint(tenant.id, ["order.paid", "order.refunded"]);

    const response = await api.request("/events", { method: "POST", body: orderPaid, apiKey: tenant.apiKey });
    const body = (await response.json()) as { id: string; type: string; deliveries: number };

    expect(response.status).toBe(202);
    expect(body).toMatchObject({ type: "order.paid", deliveries: 2 });

    const events = await api.pool.query("SELECT id, tenant_id, type, payload FROM events");
    expect(events.rows).toEqual([{ id: body.id, tenant_id: tenant.id, type: "order.paid", payload: orderPaid.payload }]);

    const deliveries = await api.pool.query<{ id: string; endpoint_id: string }>(
      "SELECT id, endpoint_id, event_id, status, attempt_count FROM deliveries ORDER BY endpoint_id",
    );
    expect(deliveries.rows.map((row) => row.endpoint_id).sort()).toEqual([billing, shipping].sort());
    expect(deliveries.rows).toEqual(
      deliveries.rows.map((row) => ({ ...row, event_id: body.id, status: "pending", attempt_count: 0 })),
    );

    // Each delivery gets exactly one pending outbox message that carries only its id.
    const outbox = await api.pool.query("SELECT routing_key, payload, published_at FROM outbox ORDER BY id");
    expect(outbox.rows).toHaveLength(2);
    expect(outbox.rows.map((row) => row.payload.deliveryId).sort()).toEqual(deliveries.rows.map((row) => row.id).sort());
    for (const row of outbox.rows) {
      // Routed to the tenant's shard, so its backlog only competes with tenants on the same shard.
      expect(row).toEqual({
        routing_key: shardRoutingKey(tenantShard(tenant.id)),
        payload: { deliveryId: expect.any(String) },
        published_at: null,
      });
    }
  });

  it("only fans out to active endpoints of the same tenant that subscribe to the event type", async () => {
    const tenant = await createTenant(api.pool, "shop");
    const other = await createTenant(api.pool, "other");
    const subscribed = await createEndpoint(tenant.id, ["order.paid"]);
    await createEndpoint(tenant.id, ["order.refunded"]);
    await createEndpoint(tenant.id, ["order.paid"], { isActive: false });
    await createEndpoint(other.id, ["order.paid"]);

    const response = await api.request("/events", { method: "POST", body: orderPaid, apiKey: tenant.apiKey });

    expect(await response.json()).toMatchObject({ deliveries: 1 });
    const deliveries = await api.pool.query("SELECT endpoint_id FROM deliveries");
    expect(deliveries.rows).toEqual([{ endpoint_id: subscribed }]);
    expect(await countRows(api.pool, "outbox")).toBe(1);
  });

  it("stores an event with no subscribers and creates no deliveries", async () => {
    const tenant = await createTenant(api.pool, "shop");

    const response = await api.request("/events", { method: "POST", body: orderPaid, apiKey: tenant.apiKey });

    expect(response.status).toBe(202);
    expect(await response.json()).toMatchObject({ deliveries: 0 });
    expect(await countRows(api.pool, "events")).toBe(1);
    expect(await countRows(api.pool, "deliveries")).toBe(0);
    expect(await countRows(api.pool, "outbox")).toBe(0);
  });

  it.each([
    ["a missing type", { payload: { orderId: 1 } }],
    ["an empty type", { type: " ", payload: { orderId: 1 } }],
    ["a payload that is not an object", { type: "order.paid", payload: [1, 2] }],
    ["a missing payload", { type: "order.paid" }],
  ])("rejects %s with 400 and stores nothing", async (_case, body) => {
    const tenant = await createTenant(api.pool, "shop");
    await createEndpoint(tenant.id, ["order.paid"]);

    const response = await api.request("/events", { method: "POST", body, apiKey: tenant.apiKey });

    expect(response.status).toBe(400);
    expect(await response.json()).toMatchObject({ error: "invalid_request" });
    expect(await countRows(api.pool, "events")).toBe(0);
    expect(await countRows(api.pool, "deliveries")).toBe(0);
    expect(await countRows(api.pool, "outbox")).toBe(0);
  });

  // The core outbox guarantee: event, deliveries and outbox messages commit or roll back together.
  // A trigger makes Postgres itself fail the outbox insert, after the event and deliveries were inserted.
  it("writes nothing when the transaction fails at commit", async () => {
    const tenant = await createTenant(api.pool, "shop");
    await createEndpoint(tenant.id, ["order.paid"]);
    // A deferred trigger runs at COMMIT, after every statement succeeded: an outbox row written
    // outside the transaction would already be committed, orphaned, by then.
    await api.pool.query(`
      CREATE FUNCTION fail_at_commit() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION 'simulated commit failure'; END $$;
      CREATE CONSTRAINT TRIGGER fail_at_commit AFTER INSERT ON events
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fail_at_commit();
    `);

    try {
      const response = await api.request("/events", { method: "POST", body: orderPaid, apiKey: tenant.apiKey });

      expect(response.status).toBe(500);
      expect(await response.json()).toEqual({ error: "internal_error" });
      expect(await countRows(api.pool, "events")).toBe(0);
      expect(await countRows(api.pool, "deliveries")).toBe(0);
      expect(await countRows(api.pool, "outbox")).toBe(0);
      expect(api.logs).toContainEqual(
        expect.objectContaining({ level: "error", context: expect.objectContaining({ tenantId: tenant.id }) }),
      );
    } finally {
      await api.pool.query("DROP TRIGGER fail_at_commit ON events; DROP FUNCTION fail_at_commit();");
    }
  });
});

describe("POST /events with an Idempotency-Key", () => {
  const key = "order-987-paid";

  async function postEvent(apiKey: string, body: unknown, idempotencyKey?: string): Promise<Response> {
    const headers: Record<string, string> = idempotencyKey === undefined ? {} : { "idempotency-key": idempotencyKey };
    return api.request("/events", { method: "POST", body, apiKey, headers });
  }

  it("creates the event once and replays the same response for a retry", async () => {
    const tenant = await createTenant(api.pool, "shop");
    await createEndpoint(tenant.id, ["order.paid"]);

    const first = await postEvent(tenant.apiKey, orderPaid, key);
    const retry = await postEvent(tenant.apiKey, orderPaid, key);

    expect(first.status).toBe(202);
    expect(first.headers.get("idempotent-replayed")).toBeNull();
    expect(retry.status).toBe(202);
    expect(retry.headers.get("idempotent-replayed")).toBe("true");
    const firstBody = await first.json();
    expect(firstBody).toMatchObject({ type: "order.paid", deliveries: 1 });
    expect(await retry.json()).toEqual(firstBody);

    expect(await countRows(api.pool, "events")).toBe(1);
    expect(await countRows(api.pool, "deliveries")).toBe(1);
    expect(await countRows(api.pool, "outbox")).toBe(1);
  });

  // The race: a client retries while the first request is still in flight. Without the unique
  // index as arbiter, every request would see "key not used yet" and insert its own event.
  // A trigger slows every event insert down so the transactions are guaranteed to overlap;
  // without it they finish too fast to race and a naive check-then-insert would pass.
  it("creates one event when requests with the same key arrive at the same time", async () => {
    const tenant = await createTenant(api.pool, "shop");
    await createEndpoint(tenant.id, ["order.paid"]);
    await api.pool.query(`
      CREATE FUNCTION slow_event_insert() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN PERFORM pg_sleep(0.2); RETURN NEW; END $$;
      CREATE TRIGGER slow_event_insert BEFORE INSERT ON events
        FOR EACH ROW EXECUTE FUNCTION slow_event_insert();
    `);

    try {
      const responses = await Promise.all(Array.from({ length: 5 }, () => postEvent(tenant.apiKey, orderPaid, key)));

      expect(responses.map((response) => response.status)).toEqual(Array(5).fill(202));
      const ids = await Promise.all(responses.map(async (response) => ((await response.json()) as { id: string }).id));
      expect(new Set(ids).size).toBe(1);
      expect(responses.filter((response) => response.headers.get("idempotent-replayed") === "true")).toHaveLength(4);
      expect(await countRows(api.pool, "events")).toBe(1);
      expect(await countRows(api.pool, "deliveries")).toBe(1);
      expect(await countRows(api.pool, "outbox")).toBe(1);
    } finally {
      await api.pool.query("DROP TRIGGER slow_event_insert ON events; DROP FUNCTION slow_event_insert();");
    }
  });

  it("treats the same payload with its keys in another order as the same request", async () => {
    const tenant = await createTenant(api.pool, "shop");

    const first = await postEvent(tenant.apiKey, { type: "order.paid", payload: { orderId: 987, amount: 15000 } }, key);
    const retry = await postEvent(tenant.apiKey, { type: "order.paid", payload: { amount: 15000, orderId: 987 } }, key);

    expect(retry.status).toBe(202);
    expect(await retry.json()).toEqual(await first.json());
    expect(await countRows(api.pool, "events")).toBe(1);
  });

  it.each([
    ["another payload", { type: "order.paid", payload: { orderId: 988, amount: 15000 } }],
    ["another type", { type: "order.refunded", payload: orderPaid.payload }],
  ])("rejects a key reused with %s with 422 and creates nothing", async (_case, body) => {
    const tenant = await createTenant(api.pool, "shop");
    await createEndpoint(tenant.id, ["order.paid", "order.refunded"]);
    await postEvent(tenant.apiKey, orderPaid, key);

    const response = await postEvent(tenant.apiKey, body, key);

    expect(response.status).toBe(422);
    expect(await response.json()).toEqual({ error: "idempotency_key_reused" });
    expect(await countRows(api.pool, "events")).toBe(1);
    expect(await countRows(api.pool, "deliveries")).toBe(1);
    expect(await countRows(api.pool, "outbox")).toBe(1);
  });

  it("scopes keys per tenant", async () => {
    const shop = await createTenant(api.pool, "shop");
    const other = await createTenant(api.pool, "other");

    const first = await postEvent(shop.apiKey, orderPaid, key);
    const second = await postEvent(other.apiKey, orderPaid, key);

    expect(second.status).toBe(202);
    expect(second.headers.get("idempotent-replayed")).toBeNull();
    const [firstBody, secondBody] = [(await first.json()) as { id: string }, (await second.json()) as { id: string }];
    expect(secondBody.id).not.toBe(firstBody.id);
    const events = await api.pool.query("SELECT tenant_id FROM events ORDER BY tenant_id");
    expect(events.rows.map((row) => row.tenant_id).sort()).toEqual([shop.id, other.id].sort());
  });

  it("creates a new event for every request without a key", async () => {
    const tenant = await createTenant(api.pool, "shop");

    await postEvent(tenant.apiKey, orderPaid);
    await postEvent(tenant.apiKey, orderPaid);

    expect(await countRows(api.pool, "events")).toBe(2);
  });

  it.each([
    ["an empty key", ""],
    ["a key longer than 255 characters", "k".repeat(256)],
  ])("rejects %s with 400 and stores nothing", async (_case, invalidKey) => {
    const tenant = await createTenant(api.pool, "shop");

    const response = await postEvent(tenant.apiKey, orderPaid, invalidKey);

    expect(response.status).toBe(400);
    expect(await response.json()).toMatchObject({
      error: "invalid_request",
      details: [expect.objectContaining({ path: "idempotency-key" })],
    });
    expect(await countRows(api.pool, "events")).toBe(0);
  });

  it("accepts a key of exactly 255 characters", async () => {
    const tenant = await createTenant(api.pool, "shop");

    const response = await postEvent(tenant.apiKey, orderPaid, "k".repeat(255));

    expect(response.status).toBe(202);
  });
});
