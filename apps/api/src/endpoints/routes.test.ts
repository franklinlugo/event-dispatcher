import type { AddressInfo } from "node:net";
import type { Server } from "node:http";
import pg from "pg";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { testDatabaseUrl } from "@event-dispatcher/shared/db/test-database";
import { createLogger } from "@event-dispatcher/shared/logger";
import { generateApiKey, hashApiKey } from "../api-key.ts";
import { createApp } from "../app.ts";

const pool = new pg.Pool({ connectionString: testDatabaseUrl() });
let server: Server;
let baseUrl: string;

beforeAll(async () => {
  const app = createApp({ pool, logger: createLogger("error") });
  server = app.listen(0);
  await new Promise<void>((resolve) => server.once("listening", () => resolve()));
  baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
});

afterAll(async () => {
  await new Promise<void>((resolve) => server.close(() => resolve()));
  await pool.end();
});

beforeEach(async () => {
  await pool.query(
    "TRUNCATE tenants, endpoints, events, deliveries, delivery_attempts, outbox RESTART IDENTITY CASCADE",
  );
});

async function createTenant(name: string): Promise<{ id: string; apiKey: string }> {
  const apiKey = generateApiKey();
  const result = await pool.query<{ id: string }>(
    "INSERT INTO tenants (name, api_key_hash) VALUES ($1, $2) RETURNING id",
    [name, hashApiKey(apiKey)],
  );
  return { id: result.rows[0]?.id ?? "", apiKey };
}

function request(path: string, init: { apiKey?: string; method?: string; body?: string } = {}) {
  const headers: Record<string, string> = { "content-type": "application/json" };
  if (init.apiKey) headers["authorization"] = `Bearer ${init.apiKey}`;
  return fetch(`${baseUrl}${path}`, { method: init.method ?? "GET", headers, body: init.body ?? null });
}

async function endpointCount(): Promise<number> {
  const result = await pool.query<{ count: string }>("SELECT count(*) FROM endpoints");
  return Number(result.rows[0]?.count);
}

const validBody = JSON.stringify({ url: "https://shop.example/webhooks", eventTypes: ["order.paid"] });

describe("authentication", () => {
  it("rejects a request without an API key", async () => {
    const response = await request("/endpoints", { method: "POST", body: validBody });

    expect(response.status).toBe(401);
    expect(await endpointCount()).toBe(0);
  });

  it("rejects an unknown API key", async () => {
    await createTenant("shop");

    const response = await request("/endpoints", { method: "POST", body: validBody, apiKey: generateApiKey() });

    expect(response.status).toBe(401);
    expect(await endpointCount()).toBe(0);
  });
});

describe("POST /endpoints", () => {
  it("creates an endpoint for the calling tenant and returns its signing secret once", async () => {
    const tenant = await createTenant("shop");

    const response = await request("/endpoints", { method: "POST", body: validBody, apiKey: tenant.apiKey });
    const body = (await response.json()) as { id: string; url: string; eventTypes: string[]; secret: string };

    expect(response.status).toBe(201);
    expect(body).toMatchObject({ url: "https://shop.example/webhooks", eventTypes: ["order.paid"] });
    expect(body.secret).toMatch(/^whsec_/);

    const stored = await pool.query("SELECT tenant_id, url, event_types, secret, is_active FROM endpoints WHERE id = $1", [
      body.id,
    ]);
    expect(stored.rows).toEqual([
      {
        tenant_id: tenant.id,
        url: "https://shop.example/webhooks",
        event_types: ["order.paid"],
        secret: body.secret,
        is_active: true,
      },
    ]);
  });

  it.each([
    ["a non-http URL", { url: "ftp://shop.example/hook", eventTypes: ["order.paid"] }],
    ["an empty event type list", { url: "https://shop.example/hook", eventTypes: [] }],
    ["a missing URL", { eventTypes: ["order.paid"] }],
  ])("rejects %s with 400 and stores nothing", async (_case, payload) => {
    const tenant = await createTenant("shop");

    const response = await request("/endpoints", { method: "POST", body: JSON.stringify(payload), apiKey: tenant.apiKey });

    expect(response.status).toBe(400);
    expect(await response.json()).toMatchObject({ error: "invalid_request" });
    expect(await endpointCount()).toBe(0);
  });

  it("rejects malformed JSON with 400", async () => {
    const tenant = await createTenant("shop");

    const response = await request("/endpoints", { method: "POST", body: "{not json", apiKey: tenant.apiKey });

    expect(response.status).toBe(400);
    expect(await endpointCount()).toBe(0);
  });
});

describe("tenant isolation", () => {
  it("does not let a tenant read another tenant's endpoints", async () => {
    const owner = await createTenant("owner");
    const other = await createTenant("other");
    const created = await request("/endpoints", { method: "POST", body: validBody, apiKey: owner.apiKey });
    const { id } = (await created.json()) as { id: string };

    const single = await request(`/endpoints/${id}`, { apiKey: other.apiKey });
    const list = await request("/endpoints", { apiKey: other.apiKey });

    expect(single.status).toBe(404);
    expect(await list.json()).toEqual({ data: [] });
  });

  it("lets the owner read its endpoint without exposing the secret", async () => {
    const owner = await createTenant("owner");
    const created = await request("/endpoints", { method: "POST", body: validBody, apiKey: owner.apiKey });
    const { id } = (await created.json()) as { id: string };

    const single = await request(`/endpoints/${id}`, { apiKey: owner.apiKey });
    const body = (await single.json()) as Record<string, unknown>;

    expect(single.status).toBe(200);
    expect(body).toMatchObject({ id, url: "https://shop.example/webhooks", isActive: true });
    expect(body).not.toHaveProperty("secret");
  });

  it("returns 404 for an id that is not a UUID", async () => {
    const owner = await createTenant("owner");

    const response = await request("/endpoints/not-a-uuid", { apiKey: owner.apiKey });

    expect(response.status).toBe(404);
  });
});
