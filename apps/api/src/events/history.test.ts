import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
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

// Events are inserted directly so each test controls created_at down to the microsecond.
async function insertEvent(
  tenantId: string,
  createdAt: string,
  options: { type?: string; payload?: Record<string, unknown> } = {},
): Promise<string> {
  const result = await api.pool.query<{ id: string }>(
    "INSERT INTO events (tenant_id, type, payload, created_at) VALUES ($1, $2, $3, $4) RETURNING id",
    [tenantId, options.type ?? "order.paid", options.payload ?? { orderId: 1 }, createdAt],
  );
  return result.rows[0]?.id ?? "";
}

async function insertEndpoint(tenantId: string, url: string): Promise<string> {
  const result = await api.pool.query<{ id: string }>(
    `INSERT INTO endpoints (tenant_id, url, secret, event_types) VALUES ($1, $2, 'whsec_test', '{order.paid}')
     RETURNING id`,
    [tenantId, url],
  );
  return result.rows[0]?.id ?? "";
}

async function insertDelivery(
  eventId: string,
  endpointId: string,
  status: string,
  attempts: { statusCode: number | null; durationMs: number; error: string | null; attemptedAt: string }[],
): Promise<string> {
  const result = await api.pool.query<{ id: string }>(
    `INSERT INTO deliveries (event_id, endpoint_id, status, attempt_count, last_attempt_at)
     VALUES ($1, $2, $3, $4, $5) RETURNING id`,
    [eventId, endpointId, status, attempts.length, attempts.at(-1)?.attemptedAt ?? null],
  );
  const deliveryId = result.rows[0]?.id ?? "";
  for (const [index, attempt] of attempts.entries()) {
    await api.pool.query(
      `INSERT INTO delivery_attempts (delivery_id, attempt_number, status_code, duration_ms, error, attempted_at)
       VALUES ($1, $2, $3, $4, $5, $6)`,
      [deliveryId, index + 1, attempt.statusCode, attempt.durationMs, attempt.error, attempt.attemptedAt],
    );
  }
  return deliveryId;
}

interface EventPage {
  data: { id: string; type: string; createdAt: string }[];
  nextCursor: string | null;
}

async function listPage(apiKey: string, query = ""): Promise<EventPage> {
  const response = await api.request(`/events${query}`, { apiKey });
  expect(response.status).toBe(200);
  return (await response.json()) as EventPage;
}

// Follows nextCursor until the last page and returns every id in the order the API gave them.
async function listAll(apiKey: string, limit: number): Promise<string[]> {
  const ids: string[] = [];
  let cursor: string | null = null;
  do {
    const query: string = `?limit=${limit}${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ""}`;
    const page = await listPage(apiKey, query);
    expect(page.data.length).toBeLessThanOrEqual(limit);
    ids.push(...page.data.map((event) => event.id));
    cursor = page.nextCursor;
  } while (cursor);
  return ids;
}

describe("GET /events", () => {
  it("rejects a request without an API key", async () => {
    const response = await api.request("/events");

    expect(response.status).toBe(401);
  });

  it("lists the tenant's events, newest first, without their payloads", async () => {
    const tenant = await createTenant(api.pool, "shop");
    const older = await insertEvent(tenant.id, "2026-12-10T12:00:00Z", { type: "order.created" });
    const newer = await insertEvent(tenant.id, "2026-12-10T13:00:00Z", { type: "order.paid" });

    const page = await listPage(tenant.apiKey);

    expect(page).toEqual({
      data: [
        { id: newer, type: "order.paid", createdAt: "2026-12-10T13:00:00.000Z" },
        { id: older, type: "order.created", createdAt: "2026-12-10T12:00:00.000Z" },
      ],
      nextCursor: null,
    });
  });

  it("never shows another tenant's events", async () => {
    const shop = await createTenant(api.pool, "shop");
    const other = await createTenant(api.pool, "other");
    const own = await insertEvent(shop.id, "2026-12-10T12:00:00Z");
    await insertEvent(other.id, "2026-12-10T12:00:01Z");

    const page = await listPage(shop.apiKey);

    expect(page.data.map((event) => event.id)).toEqual([own]);
  });

  it("pages through every event once, even several in the same millisecond or the same microsecond", async () => {
    const tenant = await createTenant(api.pool, "shop");
    // Timestamps a JavaScript Date cannot tell apart (same millisecond), plus exact ties that
    // only the id can order.
    const timestamps = [
      "2026-12-10T12:00:00.123456Z",
      "2026-12-10T12:00:00.123457Z",
      "2026-12-10T12:00:00.123458Z",
      "2026-12-10T12:00:00.123458Z",
      "2026-12-10T12:00:00.123458Z",
      "2026-12-10T12:00:00.124Z",
      "2026-12-10T12:00:01Z",
    ];
    for (const createdAt of timestamps) await insertEvent(tenant.id, createdAt);
    const expected = await api.pool.query<{ id: string }>(
      "SELECT id FROM events WHERE tenant_id = $1 ORDER BY created_at DESC, id DESC",
      [tenant.id],
    );

    const ids = await listAll(tenant.apiKey, 2);

    expect(ids).toEqual(expected.rows.map((row) => row.id));
  });

  it("does not shift pages when new events arrive between requests", async () => {
    const tenant = await createTenant(api.pool, "shop");
    const third = await insertEvent(tenant.id, "2026-12-10T12:00:00Z");
    const second = await insertEvent(tenant.id, "2026-12-10T12:00:01Z");
    const first = await insertEvent(tenant.id, "2026-12-10T12:00:02Z");

    const page1 = await listPage(tenant.apiKey, "?limit=2");
    await insertEvent(tenant.id, "2026-12-10T12:00:03Z");
    const page2 = await listPage(tenant.apiKey, `?limit=2&cursor=${encodeURIComponent(page1.nextCursor ?? "")}`);

    expect(page1.data.map((event) => event.id)).toEqual([first, second]);
    expect(page2).toEqual({ data: [expect.objectContaining({ id: third })], nextCursor: null });
  });

  it("returns 50 events by default", async () => {
    const tenant = await createTenant(api.pool, "shop");
    await api.pool.query(
      `INSERT INTO events (tenant_id, type, payload, created_at)
       SELECT $1, 'order.paid', '{}', '2026-12-10T12:00:00Z'::timestamptz + n * interval '1 second'
       FROM generate_series(1, 51) AS n`,
      [tenant.id],
    );

    const page = await listPage(tenant.apiKey);

    expect(page.data).toHaveLength(50);
    expect(page.nextCursor).not.toBeNull();
  });

  it("accepts a limit of 100", async () => {
    const tenant = await createTenant(api.pool, "shop");

    const page = await listPage(tenant.apiKey, "?limit=100");

    expect(page).toEqual({ data: [], nextCursor: null });
  });

  it.each(["?limit=0", "?limit=101", "?limit=abc", "?cursor=not-a-cursor", "?cursor=WyJ4IiwieSJd"])(
    "rejects %s with 400",
    async (query) => {
      const tenant = await createTenant(api.pool, "shop");

      const response = await api.request(`/events${query}`, { apiKey: tenant.apiKey });

      expect(response.status).toBe(400);
      expect(await response.json()).toMatchObject({ error: "invalid_request" });
    },
  );
});

describe("GET /events/:id", () => {
  it("returns the event with every delivery and its attempts in order", async () => {
    const tenant = await createTenant(api.pool, "shop");
    const billing = await insertEndpoint(tenant.id, "https://billing.example/hook");
    const crm = await insertEndpoint(tenant.id, "https://crm.example/hook");
    const eventId = await insertEvent(tenant.id, "2026-12-10T12:00:00Z", { payload: { orderId: 987, amount: 15000 } });
    const succeeded = await insertDelivery(eventId, billing, "succeeded", [
      { statusCode: 503, durationMs: 120, error: "HTTP 503", attemptedAt: "2026-12-10T12:00:01Z" },
      { statusCode: 200, durationMs: 80, error: null, attemptedAt: "2026-12-10T12:00:31Z" },
    ]);
    const dead = await insertDelivery(eventId, crm, "dead", [
      { statusCode: null, durationMs: 10000, error: "timeout", attemptedAt: "2026-12-10T12:00:01Z" },
    ]);

    const response = await api.request(`/events/${eventId}`, { apiKey: tenant.apiKey });

    expect(response.status).toBe(200);
    const body = (await response.json()) as { deliveries: { id: string }[] };
    expect(body).toEqual({
      id: eventId,
      type: "order.paid",
      payload: { orderId: 987, amount: 15000 },
      createdAt: "2026-12-10T12:00:00.000Z",
      deliveries: expect.arrayContaining([
        {
          id: succeeded,
          endpointId: billing,
          url: "https://billing.example/hook",
          replayOf: null,
          status: "succeeded",
          attemptCount: 2,
          lastAttemptAt: "2026-12-10T12:00:31.000Z",
          attempts: [
            { attemptNumber: 1, statusCode: 503, durationMs: 120, error: "HTTP 503", attemptedAt: "2026-12-10T12:00:01.000Z" },
            { attemptNumber: 2, statusCode: 200, durationMs: 80, error: null, attemptedAt: "2026-12-10T12:00:31.000Z" },
          ],
        },
        {
          id: dead,
          endpointId: crm,
          url: "https://crm.example/hook",
          replayOf: null,
          status: "dead",
          attemptCount: 1,
          lastAttemptAt: "2026-12-10T12:00:01.000Z",
          attempts: [
            { attemptNumber: 1, statusCode: null, durationMs: 10000, error: "timeout", attemptedAt: "2026-12-10T12:00:01.000Z" },
          ],
        },
      ]),
    });
    expect(body.deliveries).toHaveLength(2);
  });

  it("shows which delivery a replay comes from", async () => {
    const tenant = await createTenant(api.pool, "shop");
    const endpoint = await insertEndpoint(tenant.id, "https://billing.example/hook");
    const eventId = await insertEvent(tenant.id, "2026-12-10T12:00:00Z");
    const original = await insertDelivery(eventId, endpoint, "dead", []);
    const replay = await api.pool.query<{ id: string }>(
      "INSERT INTO deliveries (event_id, endpoint_id, replay_of) VALUES ($1, $2, $3) RETURNING id",
      [eventId, endpoint, original],
    );

    const response = await api.request(`/events/${eventId}`, { apiKey: tenant.apiKey });

    const body = (await response.json()) as { deliveries: { id: string; replayOf: string | null }[] };
    expect(body.deliveries.map(({ id, replayOf }) => ({ id, replayOf }))).toEqual([
      { id: original, replayOf: null },
      { id: replay.rows[0]?.id, replayOf: original },
    ]);
  });

  it("returns a pending delivery with no attempts yet", async () => {
    const tenant = await createTenant(api.pool, "shop");
    const endpoint = await insertEndpoint(tenant.id, "https://billing.example/hook");
    const eventId = await insertEvent(tenant.id, "2026-12-10T12:00:00Z");
    await insertDelivery(eventId, endpoint, "pending", []);

    const response = await api.request(`/events/${eventId}`, { apiKey: tenant.apiKey });

    expect(await response.json()).toMatchObject({
      deliveries: [{ status: "pending", attemptCount: 0, lastAttemptAt: null, attempts: [] }],
    });
  });

  it("returns an event with no subscribers and an empty delivery list", async () => {
    const tenant = await createTenant(api.pool, "shop");
    const eventId = await insertEvent(tenant.id, "2026-12-10T12:00:00Z");

    const response = await api.request(`/events/${eventId}`, { apiKey: tenant.apiKey });

    expect(response.status).toBe(200);
    expect(await response.json()).toMatchObject({ id: eventId, deliveries: [] });
  });

  it("answers 404 for another tenant's event, so its existence is not revealed", async () => {
    const shop = await createTenant(api.pool, "shop");
    const other = await createTenant(api.pool, "other");
    const othersEvent = await insertEvent(other.id, "2026-12-10T12:00:00Z");

    const response = await api.request(`/events/${othersEvent}`, { apiKey: shop.apiKey });

    expect(response.status).toBe(404);
    expect(await response.json()).toEqual({ error: "not_found" });
  });

  it.each(["00000000-0000-4000-8000-000000000000", "not-a-uuid"])("answers 404 for the unknown id %s", async (id) => {
    const tenant = await createTenant(api.pool, "shop");

    const response = await api.request(`/events/${id}`, { apiKey: tenant.apiKey });

    expect(response.status).toBe(404);
  });
});
