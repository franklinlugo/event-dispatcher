import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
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
      expect(row).toEqual({ routing_key: "delivery.requested", payload: { deliveryId: expect.any(String) }, published_at: null });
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
  it("writes nothing when the outbox insert fails halfway through", async () => {
    const tenant = await createTenant(api.pool, "shop");
    await createEndpoint(tenant.id, ["order.paid"]);
    await api.pool.query(`
      CREATE FUNCTION fail_outbox_insert() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION 'simulated outbox failure'; END $$;
      CREATE TRIGGER fail_outbox_insert BEFORE INSERT ON outbox
        FOR EACH ROW EXECUTE FUNCTION fail_outbox_insert();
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
      await api.pool.query("DROP TRIGGER fail_outbox_insert ON outbox; DROP FUNCTION fail_outbox_insert();");
    }
  });
});
