import { createHmac } from "node:crypto";
import pg from "pg";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { testDatabaseUrl } from "@event-dispatcher/shared/db/test-database";
import { deliver } from "./deliver.ts";
import { resetDatabase, seedDelivery, startReceiver, TEST_SIGNING_SECRET, unusedUrl, type Receiver } from "./test-helpers.ts";

let pool: pg.Pool;
const receivers: Receiver[] = [];
const options = { timeoutMs: 200, maxAttempts: 3 };

async function receiver(respond?: Parameters<typeof startReceiver>[0]): Promise<Receiver> {
  const started = await startReceiver(respond);
  receivers.push(started);
  return started;
}

async function deliveryRow(id: string) {
  const result = await pool.query("SELECT status, attempt_count, last_attempt_at FROM deliveries WHERE id = $1", [id]);
  return result.rows[0];
}

async function attempts(id: string) {
  const result = await pool.query(
    "SELECT attempt_number, status_code, duration_ms, error FROM delivery_attempts WHERE delivery_id = $1 ORDER BY attempt_number",
    [id],
  );
  return result.rows;
}

beforeAll(() => {
  pool = new pg.Pool({ connectionString: testDatabaseUrl() });
});

afterAll(async () => {
  await pool.end();
});

beforeEach(async () => {
  await resetDatabase(pool);
});

afterEach(async () => {
  await Promise.all(receivers.splice(0).map((started) => started.close()));
});

describe("deliver", () => {
  it("POSTs the event to the endpoint and marks the delivery succeeded", async () => {
    const endpoint = await receiver();
    const seeded = await seedDelivery(pool, endpoint.url);

    const outcome = await deliver(pool, seeded.deliveryId, options);

    expect(outcome).toMatchObject({ kind: "attempted", succeeded: true, attemptNumber: 1, statusCode: 200 });
    expect(endpoint.requests).toHaveLength(1);
    const [request] = endpoint.requests;
    expect(request).toMatchObject({ method: "POST", path: "/webhooks" });
    expect(request?.headers["content-type"]).toBe("application/json");
    const body = JSON.parse(request?.body ?? "");
    expect(body).toEqual({ type: "order.paid", timestamp: expect.any(String), data: { orderId: 42 } });
    expect(Number.isNaN(Date.parse(body.timestamp))).toBe(false);

    expect(await deliveryRow(seeded.deliveryId)).toMatchObject({ status: "succeeded", attempt_count: 1 });
    expect((await deliveryRow(seeded.deliveryId)).last_attempt_at).toBeInstanceOf(Date);
    expect(await attempts(seeded.deliveryId)).toEqual([
      { attempt_number: 1, status_code: 200, duration_ms: expect.any(Number), error: null },
    ]);
  });

  it("records a non-2xx response as a failed attempt", async () => {
    const endpoint = await receiver((_req, res) => res.writeHead(500).end("boom"));
    const seeded = await seedDelivery(pool, endpoint.url);

    const outcome = await deliver(pool, seeded.deliveryId, options);

    expect(outcome).toMatchObject({ kind: "attempted", succeeded: false, statusCode: 500, status: "retrying" });
    expect(await deliveryRow(seeded.deliveryId)).toMatchObject({ status: "retrying", attempt_count: 1 });
    expect(await attempts(seeded.deliveryId)).toEqual([
      { attempt_number: 1, status_code: 500, duration_ms: expect.any(Number), error: null },
    ]);
  });

  it("records a timeout when the endpoint does not answer in time", async () => {
    const endpoint = await receiver(() => {}); // never responds
    const seeded = await seedDelivery(pool, endpoint.url);

    const outcome = await deliver(pool, seeded.deliveryId, options);

    expect(outcome).toMatchObject({ kind: "attempted", succeeded: false, statusCode: null });
    expect(await deliveryRow(seeded.deliveryId)).toMatchObject({ status: "retrying", attempt_count: 1 });
    expect(await attempts(seeded.deliveryId)).toEqual([
      { attempt_number: 1, status_code: null, duration_ms: expect.any(Number), error: "timeout after 200ms" },
    ]);
  });

  it("records a refused connection as a failed attempt", async () => {
    const seeded = await seedDelivery(pool, await unusedUrl());

    await deliver(pool, seeded.deliveryId, options);

    const [attempt] = await attempts(seeded.deliveryId);
    expect(attempt).toMatchObject({ status_code: null, error: expect.stringContaining("ECONNREFUSED") });
    expect(await deliveryRow(seeded.deliveryId)).toMatchObject({ status: "retrying" });
  });

  it("records why a connection failed when the host has several addresses", async () => {
    // localhost resolves to ::1 and 127.0.0.1; fetch tries both and reports an AggregateError
    // whose own message is empty, with one error per address inside.
    const seeded = await seedDelivery(pool, (await unusedUrl()).replace("127.0.0.1", "localhost"));

    await deliver(pool, seeded.deliveryId, options);

    const [attempt] = await attempts(seeded.deliveryId);
    expect(attempt).toMatchObject({ status_code: null, error: expect.stringContaining("ECONNREFUSED") });
  });

  it("does not follow redirects and counts them as failures", async () => {
    const target = await receiver();
    const endpoint = await receiver((_req, res) => res.writeHead(302, { location: target.url }).end());
    const seeded = await seedDelivery(pool, endpoint.url);

    const outcome = await deliver(pool, seeded.deliveryId, options);

    expect(outcome).toMatchObject({ succeeded: false, statusCode: 302 });
    expect(target.requests).toHaveLength(0);
  });

  it("signs the webhook so the receiver can verify it with the endpoint secret", async () => {
    const endpoint = await receiver();
    const seeded = await seedDelivery(pool, endpoint.url);
    const now = new Date("2026-12-08T12:00:00Z");

    await deliver(pool, seeded.deliveryId, { ...options, now: () => now });

    const [request] = endpoint.requests;
    const id = request?.headers["webhook-id"];
    const timestamp = request?.headers["webhook-timestamp"];
    expect(id).toBe(seeded.eventId);
    expect(timestamp).toBe(String(now.getTime() / 1000));
    // Verified the way a receiver would, independently of signWebhook.
    const key = Buffer.from(TEST_SIGNING_SECRET.slice("whsec_".length), "base64");
    const expected = createHmac("sha256", key).update(`${id}.${timestamp}.${request?.body}`).digest("base64");
    expect(request?.headers["webhook-signature"]).toBe(`v1,${expected}`);
  });

  it("keeps the webhook id across retries while the timestamp and signature change", async () => {
    let calls = 0;
    const endpoint = await receiver((_req, res) => res.writeHead(++calls === 1 ? 503 : 200).end());
    const seeded = await seedDelivery(pool, endpoint.url);

    await deliver(pool, seeded.deliveryId, { ...options, now: () => new Date("2026-12-08T12:00:00Z") });
    await deliver(pool, seeded.deliveryId, { ...options, now: () => new Date("2026-12-08T12:00:10Z") });

    const [first, second] = endpoint.requests.map((request) => request.headers);
    expect(second?.["webhook-id"]).toBe(first?.["webhook-id"]);
    expect(first?.["webhook-timestamp"]).toBe("1796731200");
    expect(second?.["webhook-timestamp"]).toBe("1796731210");
    expect(second?.["webhook-signature"]).not.toBe(first?.["webhook-signature"]);
  });

  it("numbers attempts in order across retries", async () => {
    let calls = 0;
    const endpoint = await receiver((_req, res) => res.writeHead(++calls === 1 ? 503 : 200).end());
    const seeded = await seedDelivery(pool, endpoint.url);

    await deliver(pool, seeded.deliveryId, options);
    await deliver(pool, seeded.deliveryId, options);

    expect((await attempts(seeded.deliveryId)).map((row) => [row.attempt_number, row.status_code])).toEqual([
      [1, 503],
      [2, 200],
    ]);
    expect(await deliveryRow(seeded.deliveryId)).toMatchObject({ status: "succeeded", attempt_count: 2 });
  });

  it("skips a delivery that already succeeded, so a duplicate message sends nothing", async () => {
    const endpoint = await receiver();
    const seeded = await seedDelivery(pool, endpoint.url);
    await deliver(pool, seeded.deliveryId, options);

    const outcome = await deliver(pool, seeded.deliveryId, options);

    expect(outcome).toEqual({ kind: "skipped", reason: "already_succeeded" });
    expect(endpoint.requests).toHaveLength(1);
    expect(await attempts(seeded.deliveryId)).toHaveLength(1);
  });

  it("treats a 4xx response as retryable", async () => {
    const endpoint = await receiver((_req, res) => res.writeHead(404).end());
    const seeded = await seedDelivery(pool, endpoint.url);

    const outcome = await deliver(pool, seeded.deliveryId, options);

    expect(outcome).toMatchObject({ succeeded: false, statusCode: 404, status: "retrying" });
    expect(await deliveryRow(seeded.deliveryId)).toMatchObject({ status: "retrying" });
  });

  it("marks the delivery dead when the last attempt fails", async () => {
    const endpoint = await receiver((_req, res) => res.writeHead(500).end());
    const seeded = await seedDelivery(pool, endpoint.url);

    const outcomes = [];
    for (let i = 0; i < 3; i++) outcomes.push(await deliver(pool, seeded.deliveryId, options));

    expect(outcomes.map((outcome) => outcome.kind === "attempted" && outcome.status)).toEqual(["retrying", "retrying", "dead"]);
    expect(await deliveryRow(seeded.deliveryId)).toMatchObject({ status: "dead", attempt_count: 3 });
  });

  it("skips a dead delivery, so a duplicate message sends nothing", async () => {
    const endpoint = await receiver((_req, res) => res.writeHead(500).end());
    const seeded = await seedDelivery(pool, endpoint.url);
    for (let i = 0; i < 3; i++) await deliver(pool, seeded.deliveryId, options);

    const outcome = await deliver(pool, seeded.deliveryId, options);

    expect(outcome).toEqual({ kind: "skipped", reason: "dead" });
    expect(endpoint.requests).toHaveLength(3);
  });

  it("skips a delivery that does not exist", async () => {
    const outcome = await deliver(pool, "00000000-0000-4000-8000-000000000000", options);

    expect(outcome).toEqual({ kind: "skipped", reason: "not_found" });
  });
});

describe("deliver: result outbox", () => {
  async function results() {
    const result = await pool.query(
      "SELECT topic, message_key, payload, published_at FROM result_outbox ORDER BY id",
    );
    return result.rows;
  }

  it("stores one result message per attempt, keyed by tenant, in the attempt's transaction", async () => {
    const endpoint = await receiver();
    const seeded = await seedDelivery(pool, endpoint.url);

    await deliver(pool, seeded.deliveryId, options);

    const [attempt] = (
      await pool.query<{ attempted_at: Date }>("SELECT attempted_at FROM delivery_attempts WHERE delivery_id = $1", [
        seeded.deliveryId,
      ])
    ).rows;
    expect(await results()).toEqual([
      {
        topic: "delivery.results",
        message_key: seeded.tenantId,
        published_at: null,
        payload: {
          resultId: `${seeded.deliveryId}:1`,
          tenantId: seeded.tenantId,
          eventId: seeded.eventId,
          deliveryId: seeded.deliveryId,
          endpointId: seeded.endpointId,
          attemptNumber: 1,
          succeeded: true,
          statusCode: 200,
          durationMs: expect.any(Number),
          error: null,
          deliveryStatus: "succeeded",
          attemptedAt: attempt?.attempted_at.toISOString(),
        },
      },
    ]);
  });

  it("stores failed attempts too, with the delivery's new status", async () => {
    const seeded = await seedDelivery(pool, await unusedUrl());

    await deliver(pool, seeded.deliveryId, options);
    await deliver(pool, seeded.deliveryId, options);
    await deliver(pool, seeded.deliveryId, options);

    const payloads = (await results()).map((row) => row.payload);
    expect(payloads).toMatchObject([
      { resultId: `${seeded.deliveryId}:1`, attemptNumber: 1, succeeded: false, statusCode: null, deliveryStatus: "retrying" },
      { resultId: `${seeded.deliveryId}:2`, attemptNumber: 2, succeeded: false, statusCode: null, deliveryStatus: "retrying" },
      { resultId: `${seeded.deliveryId}:3`, attemptNumber: 3, succeeded: false, statusCode: null, deliveryStatus: "dead" },
    ]);
    expect(payloads[0].error).toEqual(expect.any(String));
  });

  it("records neither the attempt nor the result when the result cannot be stored", async () => {
    const endpoint = await receiver();
    const seeded = await seedDelivery(pool, endpoint.url);
    await pool.query(`
      CREATE FUNCTION fail_result_outbox() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN RAISE EXCEPTION 'result outbox unavailable'; END $$;
      CREATE TRIGGER fail_result_outbox BEFORE INSERT ON result_outbox
      FOR EACH ROW EXECUTE FUNCTION fail_result_outbox();
    `);
    try {
      await expect(deliver(pool, seeded.deliveryId, options)).rejects.toThrow("result outbox unavailable");
    } finally {
      await pool.query("DROP TRIGGER fail_result_outbox ON result_outbox; DROP FUNCTION fail_result_outbox();");
    }

    expect(await deliveryRow(seeded.deliveryId)).toMatchObject({ status: "pending", attempt_count: 0 });
    expect(await attempts(seeded.deliveryId)).toEqual([]);
    expect(await results()).toEqual([]);
  });
});
