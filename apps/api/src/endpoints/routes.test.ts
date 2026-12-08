import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { generateApiKey } from "../api-key.ts";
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
});

const validBody = { url: "https://shop.example/webhooks", eventTypes: ["order.paid"] };

describe("authentication", () => {
  it("rejects a request without an API key", async () => {
    const response = await api.request("/endpoints", { method: "POST", body: validBody });

    expect(response.status).toBe(401);
    expect(await countRows(api.pool, "endpoints")).toBe(0);
  });

  it("rejects an unknown API key", async () => {
    await createTenant(api.pool, "shop");

    const response = await api.request("/endpoints", { method: "POST", body: validBody, apiKey: generateApiKey() });

    expect(response.status).toBe(401);
    expect(await countRows(api.pool, "endpoints")).toBe(0);
  });
});

describe("POST /endpoints", () => {
  it("creates an endpoint for the calling tenant and returns its signing secret once", async () => {
    const tenant = await createTenant(api.pool, "shop");

    const response = await api.request("/endpoints", { method: "POST", body: validBody, apiKey: tenant.apiKey });
    const body = (await response.json()) as { id: string; url: string; eventTypes: string[]; secret: string };

    expect(response.status).toBe(201);
    expect(body).toMatchObject({ url: "https://shop.example/webhooks", eventTypes: ["order.paid"] });
    // Standard Webhooks format: "whsec_" + standard base64 of 24 random bytes.
    expect(body.secret).toMatch(/^whsec_[A-Za-z0-9+/]{32}$/);
    expect(Buffer.from(body.secret.slice("whsec_".length), "base64")).toHaveLength(24);

    const stored = await api.pool.query(
      "SELECT tenant_id, url, event_types, secret, is_active FROM endpoints WHERE id = $1",
      [body.id],
    );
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
    const tenant = await createTenant(api.pool, "shop");

    const response = await api.request("/endpoints", { method: "POST", body: payload, apiKey: tenant.apiKey });

    expect(response.status).toBe(400);
    expect(await response.json()).toMatchObject({ error: "invalid_request" });
    expect(await countRows(api.pool, "endpoints")).toBe(0);
  });

  it("rejects malformed JSON with 400", async () => {
    const tenant = await createTenant(api.pool, "shop");

    const response = await api.request("/endpoints", { method: "POST", body: "{not json", apiKey: tenant.apiKey });

    expect(response.status).toBe(400);
    expect(await countRows(api.pool, "endpoints")).toBe(0);
  });
});

describe("tenant isolation", () => {
  it("does not let a tenant read another tenant's endpoints", async () => {
    const owner = await createTenant(api.pool, "owner");
    const other = await createTenant(api.pool, "other");
    const created = await api.request("/endpoints", { method: "POST", body: validBody, apiKey: owner.apiKey });
    const { id } = (await created.json()) as { id: string };

    const single = await api.request(`/endpoints/${id}`, { apiKey: other.apiKey });
    const list = await api.request("/endpoints", { apiKey: other.apiKey });

    expect(single.status).toBe(404);
    expect(await list.json()).toEqual({ data: [] });
  });

  it("lets the owner read its endpoint without exposing the secret", async () => {
    const owner = await createTenant(api.pool, "owner");
    const created = await api.request("/endpoints", { method: "POST", body: validBody, apiKey: owner.apiKey });
    const { id } = (await created.json()) as { id: string };

    const single = await api.request(`/endpoints/${id}`, { apiKey: owner.apiKey });
    const body = (await single.json()) as Record<string, unknown>;

    expect(single.status).toBe(200);
    expect(body).toMatchObject({ id, url: "https://shop.example/webhooks", isActive: true });
    expect(body).not.toHaveProperty("secret");
  });

  it("returns 404 for an id that is not a UUID", async () => {
    const owner = await createTenant(api.pool, "owner");

    const response = await api.request("/endpoints/not-a-uuid", { apiKey: owner.apiKey });

    expect(response.status).toBe(404);
  });
});
