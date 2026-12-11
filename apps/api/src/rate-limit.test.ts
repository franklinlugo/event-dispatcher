import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { RATE_LIMIT_BURST, RATE_LIMIT_PER_SECOND } from "./rate-limit.ts";
import { countRows, createTenant, resetDatabase, startTestApi, type TestApi } from "./test-helpers.ts";

let api: TestApi;
const start = new Date("2026-12-08T12:00:00Z");
const at = (msAfterStart: number) => new Date(start.getTime() + msAfterStart);

// An empty body fails validation (400) but still spends a token: the limit is checked first.
// That keeps these tests fast, since no event is written.
const invalidBody = {};
const validBody = { type: "order.paid", payload: { orderId: 1 } };

async function post(apiKey: string, body: unknown = invalidBody): Promise<Response> {
  return api.request("/events", { method: "POST", body, apiKey });
}

async function spendBurst(apiKey: string): Promise<void> {
  for (let i = 0; i < RATE_LIMIT_BURST; i++) {
    expect((await post(apiKey)).status).toBe(400);
  }
}

beforeAll(async () => {
  api = await startTestApi();
});

afterAll(async () => {
  await api.close();
});

beforeEach(async () => {
  await resetDatabase(api.pool);
  api.logs.length = 0;
  api.clock.now = start;
});

describe("rate limiting on POST /events", () => {
  it("allows a burst and then answers 429 with Retry-After", async () => {
    const tenant = await createTenant(api.pool, "shop");
    await spendBurst(tenant.apiKey);

    const limited = await post(tenant.apiKey, validBody);

    expect(limited.status).toBe(429);
    expect(limited.headers.get("retry-after")).toBe("1");
    expect(await limited.json()).toEqual({ error: "rate_limited" });
    expect(await countRows(api.pool, "events")).toBe(0);
    expect(api.logs).toContainEqual(
      expect.objectContaining({ level: "warn", msg: "rate limited", context: { tenantId: tenant.id } }),
    );
  });

  it("refills tokens as time passes", async () => {
    const tenant = await createTenant(api.pool, "shop");
    await spendBurst(tenant.apiKey);

    api.clock.now = at(100); // 100 ms at 50 tokens per second: 5 tokens
    const refilled = RATE_LIMIT_PER_SECOND / 10;
    for (let i = 0; i < refilled; i++) expect((await post(tenant.apiKey)).status).toBe(400);
    expect((await post(tenant.apiKey)).status).toBe(429);
  });

  it("never refills beyond the burst size", async () => {
    const tenant = await createTenant(api.pool, "shop");
    expect((await post(tenant.apiKey)).status).toBe(400);

    api.clock.now = at(60_000); // a minute idle: back to a full bucket, not 3000 tokens
    await spendBurst(tenant.apiKey);
    expect((await post(tenant.apiKey)).status).toBe(429);
  });

  it("keeps a separate budget per tenant", async () => {
    const noisy = await createTenant(api.pool, "noisy");
    const quiet = await createTenant(api.pool, "quiet");
    await spendBurst(noisy.apiKey);

    const response = await post(quiet.apiKey, validBody);

    expect(response.status).toBe(202);
    expect(await countRows(api.pool, "events")).toBe(1);
  });

  it("does not let concurrent requests spend more than the budget", async () => {
    const tenant = await createTenant(api.pool, "shop");
    const extra = 20;

    const responses = await Promise.all(
      Array.from({ length: RATE_LIMIT_BURST + extra }, () => post(tenant.apiKey)),
    );

    const statuses = responses.map((response) => response.status);
    expect(statuses.filter((status) => status === 400)).toHaveLength(RATE_LIMIT_BURST);
    expect(statuses.filter((status) => status === 429)).toHaveLength(extra);
  });

  it("does not limit reading events", async () => {
    const tenant = await createTenant(api.pool, "shop");
    await spendBurst(tenant.apiKey);

    const response = await api.request("/events", { apiKey: tenant.apiKey });

    expect(response.status).toBe(200);
  });

  it("does not spend publishing tokens on reads", async () => {
    const tenant = await createTenant(api.pool, "shop");
    for (let i = 0; i < RATE_LIMIT_BURST; i++) {
      expect((await api.request("/events", { apiKey: tenant.apiKey })).status).toBe(200);
    }

    expect((await post(tenant.apiKey)).status).toBe(400);
  });

  it("does not limit endpoint management", async () => {
    const tenant = await createTenant(api.pool, "shop");
    await spendBurst(tenant.apiKey);

    const response = await api.request("/endpoints", {
      method: "POST",
      apiKey: tenant.apiKey,
      body: { url: "https://receiver.example/hook", eventTypes: ["order.paid"] },
    });

    expect(response.status).toBe(201);
  });
});
