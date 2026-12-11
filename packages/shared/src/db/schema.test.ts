import pg from "pg";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { testDatabaseUrl } from "./test-database.ts";

// These tests prove the database itself rejects invalid states, even if application code has a bug.
const client = new pg.Client({ connectionString: testDatabaseUrl() });

beforeAll(async () => {
  await client.connect();
});

afterAll(async () => {
  await client.end();
});

beforeEach(async () => {
  await client.query(
    "TRUNCATE tenants, endpoints, events, deliveries, delivery_attempts, outbox, result_outbox RESTART IDENTITY CASCADE",
  );
});

async function seedDelivery(): Promise<{ eventId: string; endpointId: string; deliveryId: string }> {
  const tenant = await client.query<{ id: string }>(
    "INSERT INTO tenants (name, api_key_hash) VALUES ('shop', 'hash') RETURNING id",
  );
  const tenantId = tenant.rows[0]?.id;
  const endpoint = await client.query<{ id: string }>(
    "INSERT INTO endpoints (tenant_id, url, secret, event_types) VALUES ($1, 'https://example.test/hook', 'secret', ARRAY['order.paid']) RETURNING id",
    [tenantId],
  );
  const event = await client.query<{ id: string }>(
    "INSERT INTO events (tenant_id, type, payload) VALUES ($1, 'order.paid', '{}') RETURNING id",
    [tenantId],
  );
  const endpointId = endpoint.rows[0]?.id ?? "";
  const eventId = event.rows[0]?.id ?? "";
  const delivery = await client.query<{ id: string }>(
    "INSERT INTO deliveries (event_id, endpoint_id) VALUES ($1, $2) RETURNING id",
    [eventId, endpointId],
  );
  return { eventId, endpointId, deliveryId: delivery.rows[0]?.id ?? "" };
}

describe("schema constraints", () => {
  it("rejects a second delivery of the same event to the same endpoint", async () => {
    const { eventId, endpointId } = await seedDelivery();

    await expect(
      client.query("INSERT INTO deliveries (event_id, endpoint_id) VALUES ($1, $2)", [eventId, endpointId]),
    ).rejects.toMatchObject({ code: "23505", constraint: "deliveries_event_id_endpoint_id_original_idx" });
  });

  it("accepts a replay of a delivery to the same endpoint", async () => {
    const { eventId, endpointId, deliveryId } = await seedDelivery();

    await client.query("INSERT INTO deliveries (event_id, endpoint_id, replay_of) VALUES ($1, $2, $3)", [
      eventId,
      endpointId,
      deliveryId,
    ]);

    const count = await client.query<{ count: string }>("SELECT count(*) FROM deliveries WHERE event_id = $1", [eventId]);
    expect(count.rows[0]?.count).toBe("2");
  });

  it("rejects a second replay of the same delivery", async () => {
    const { eventId, endpointId, deliveryId } = await seedDelivery();
    const insertReplay = () =>
      client.query("INSERT INTO deliveries (event_id, endpoint_id, replay_of) VALUES ($1, $2, $3)", [
        eventId,
        endpointId,
        deliveryId,
      ]);

    await insertReplay();
    await expect(insertReplay()).rejects.toMatchObject({ code: "23505", constraint: "deliveries_replay_of_key" });
  });

  it("rejects an unknown delivery status", async () => {
    const { deliveryId } = await seedDelivery();

    await expect(
      client.query("UPDATE deliveries SET status = 'delivered' WHERE id = $1", [deliveryId]),
    ).rejects.toMatchObject({ code: "23514", constraint: "deliveries_status_check" });
  });

  it("rejects recording the same attempt number twice for one delivery", async () => {
    const { deliveryId } = await seedDelivery();
    const insertAttempt = () =>
      client.query(
        "INSERT INTO delivery_attempts (delivery_id, attempt_number, status_code, duration_ms) VALUES ($1, 1, 500, 120)",
        [deliveryId],
      );

    await insertAttempt();
    await expect(insertAttempt()).rejects.toMatchObject({
      code: "23505",
      constraint: "delivery_attempts_delivery_id_attempt_number_key",
    });
  });

  it("rejects an endpoint subscribed to no event types", async () => {
    const tenant = await client.query<{ id: string }>(
      "INSERT INTO tenants (name, api_key_hash) VALUES ('shop', 'hash') RETURNING id",
    );

    await expect(
      client.query(
        "INSERT INTO endpoints (tenant_id, url, secret, event_types) VALUES ($1, 'https://example.test/hook', 'secret', '{}')",
        [tenant.rows[0]?.id],
      ),
    ).rejects.toMatchObject({ code: "23514", constraint: "endpoints_event_types_check" });
  });
});
