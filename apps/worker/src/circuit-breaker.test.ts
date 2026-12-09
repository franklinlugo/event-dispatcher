import pg from "pg";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { testDatabaseUrl } from "@event-dispatcher/shared/db/test-database";
import { CIRCUIT_COOLDOWN_MS, CIRCUIT_FAILURE_THRESHOLD } from "./circuit-breaker.ts";
import { deliver } from "./deliver.ts";
import { addDelivery, addEndpoint, resetDatabase, seedDelivery, startReceiver, type Receiver } from "./test-helpers.ts";

let pool: pg.Pool;
const receivers: Receiver[] = [];
const start = new Date("2026-12-08T12:00:00Z");
const at = (msAfterStart: number) => new Date(start.getTime() + msAfterStart);

// Plenty of attempts so a delivery does not die while the circuit opens and closes.
function options(now: Date) {
  return { timeoutMs: 200, maxAttempts: 20, now: () => now };
}

// A receiver whose answer the test can switch between failing and healthy.
async function switchableReceiver(): Promise<Receiver & { state: { healthy: boolean } }> {
  const state = { healthy: false };
  const started = await startReceiver((_req, res) => res.writeHead(state.healthy ? 200 : 500).end());
  receivers.push(started);
  return Object.assign(started, { state });
}

// Fails enough attempts against the endpoint to open its circuit at `start`.
async function openCircuit(target: { tenantId: string; endpointId: string }): Promise<void> {
  for (let i = 0; i < CIRCUIT_FAILURE_THRESHOLD; i++) {
    const seeded = await addDelivery(pool, target);
    const outcome = await deliver(pool, seeded.deliveryId, options(start));
    expect(outcome).toMatchObject({ kind: "attempted", succeeded: false, statusCode: 500 });
  }
}

async function lastAttempt(deliveryId: string) {
  const result = await pool.query(
    `SELECT attempt_number, status_code, duration_ms, error FROM delivery_attempts
     WHERE delivery_id = $1 ORDER BY attempt_number DESC LIMIT 1`,
    [deliveryId],
  );
  return result.rows[0];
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

describe("circuit breaker", () => {
  it("opens after consecutive failures and fails the next attempt without calling the endpoint", async () => {
    const endpoint = await switchableReceiver();
    const target = await seedDelivery(pool, endpoint.url);
    await openCircuit(target);
    expect(endpoint.requests).toHaveLength(CIRCUIT_FAILURE_THRESHOLD);

    const next = await addDelivery(pool, target);
    const outcome = await deliver(pool, next.deliveryId, options(at(1000)));

    expect(endpoint.requests).toHaveLength(CIRCUIT_FAILURE_THRESHOLD);
    expect(outcome).toMatchObject({
      kind: "attempted",
      succeeded: false,
      status: "retrying",
      attemptNumber: 1,
      statusCode: null,
      durationMs: 0,
      error: "circuit open",
    });
    expect(await lastAttempt(next.deliveryId)).toEqual({
      attempt_number: 1,
      status_code: null,
      duration_ms: 0,
      error: "circuit open",
    });
  });

  it("still marks a delivery dead when its last attempt hits an open circuit", async () => {
    const endpoint = await switchableReceiver();
    const target = await seedDelivery(pool, endpoint.url);
    await openCircuit(target);

    const next = await addDelivery(pool, target);
    const outcome = await deliver(pool, next.deliveryId, { ...options(at(1000)), maxAttempts: 1 });

    expect(outcome).toMatchObject({ kind: "attempted", status: "dead", error: "circuit open" });
  });

  it("resets the failure count after a successful response", async () => {
    const endpoint = await switchableReceiver();
    const target = await seedDelivery(pool, endpoint.url);
    const send = async () => deliver(pool, (await addDelivery(pool, target)).deliveryId, options(start));

    for (let i = 0; i < CIRCUIT_FAILURE_THRESHOLD - 1; i++) await send();
    endpoint.state.healthy = true;
    await send();
    endpoint.state.healthy = false;
    for (let i = 0; i < CIRCUIT_FAILURE_THRESHOLD - 1; i++) await send();
    const outcome = await send();

    // 4 failures, 1 success, 4 failures: never 5 in a row, so the last one still reaches the endpoint.
    expect(outcome).toMatchObject({ kind: "attempted", statusCode: 500 });
    expect(endpoint.requests).toHaveLength(2 * CIRCUIT_FAILURE_THRESHOLD);
  });

  it("lets one trial through after the cooldown and closes the circuit when it succeeds", async () => {
    const endpoint = await switchableReceiver();
    const target = await seedDelivery(pool, endpoint.url);
    await openCircuit(target);
    endpoint.state.healthy = true;

    const beforeCooldown = await deliver(pool, (await addDelivery(pool, target)).deliveryId, options(at(CIRCUIT_COOLDOWN_MS - 1)));
    expect(beforeCooldown).toMatchObject({ error: "circuit open" });

    const trial = await deliver(pool, (await addDelivery(pool, target)).deliveryId, options(at(CIRCUIT_COOLDOWN_MS)));
    expect(trial).toMatchObject({ kind: "attempted", succeeded: true, statusCode: 200 });

    const afterTrial = await deliver(pool, (await addDelivery(pool, target)).deliveryId, options(at(CIRCUIT_COOLDOWN_MS)));
    expect(afterTrial).toMatchObject({ kind: "attempted", succeeded: true, statusCode: 200 });
    expect(endpoint.requests).toHaveLength(CIRCUIT_FAILURE_THRESHOLD + 2);
  });

  it("reopens the circuit for another cooldown when the trial fails", async () => {
    const endpoint = await switchableReceiver();
    const target = await seedDelivery(pool, endpoint.url);
    await openCircuit(target);
    const send = async (now: Date) => deliver(pool, (await addDelivery(pool, target)).deliveryId, options(now));

    expect(await send(at(CIRCUIT_COOLDOWN_MS))).toMatchObject({ statusCode: 500 });
    expect(await send(at(2 * CIRCUIT_COOLDOWN_MS - 1))).toMatchObject({ error: "circuit open" });
    expect(await send(at(2 * CIRCUIT_COOLDOWN_MS))).toMatchObject({ statusCode: 500 });
    expect(endpoint.requests).toHaveLength(CIRCUIT_FAILURE_THRESHOLD + 2);
  });

  // Several workers see the cooldown end at the same time; only one of them may send the trial.
  // The trial fails, so the circuit stays open and no late loser can find it closed.
  it("sends a single trial when several deliveries reach a half-open circuit at once", async () => {
    const endpoint = await switchableReceiver();
    const target = await seedDelivery(pool, endpoint.url);
    await openCircuit(target);
    const deliveries = await Promise.all(Array.from({ length: 5 }, () => addDelivery(pool, target)));

    const outcomes = await Promise.all(
      deliveries.map((seeded) => deliver(pool, seeded.deliveryId, options(at(CIRCUIT_COOLDOWN_MS)))),
    );

    expect(endpoint.requests).toHaveLength(CIRCUIT_FAILURE_THRESHOLD + 1);
    expect(outcomes.filter((outcome) => outcome.kind === "attempted" && outcome.statusCode === 500)).toHaveLength(1);
    expect(outcomes.filter((outcome) => outcome.kind === "attempted" && outcome.error === "circuit open")).toHaveLength(4);
  });

  it("does not count attempts that hit an open circuit as endpoint failures", async () => {
    const endpoint = await switchableReceiver();
    const target = await seedDelivery(pool, endpoint.url);
    await openCircuit(target);

    for (let i = 0; i < 3; i++) await deliver(pool, (await addDelivery(pool, target)).deliveryId, options(at(1000)));

    const row = await pool.query("SELECT consecutive_failures FROM endpoints WHERE id = $1", [target.endpointId]);
    expect(row.rows[0]).toEqual({ consecutive_failures: CIRCUIT_FAILURE_THRESHOLD });
  });

  // A request sent before the circuit opened can fail after it opened. Its failure must not move
  // the open window back to its own earlier start time, which would let a trial in too soon.
  it("never moves the open window earlier when a request that started before it fails late", async () => {
    const held: Array<() => void> = [];
    const state = { hold: false };
    const endpoint = await startReceiver((_req, res) => {
      const fail = () => res.writeHead(500).end();
      if (state.hold) held.push(fail);
      else fail();
    });
    receivers.push(endpoint);
    const target = await seedDelivery(pool, endpoint.url);
    const send = async (now: Date) => deliver(pool, (await addDelivery(pool, target)).deliveryId, options(now));

    for (let i = 0; i < CIRCUIT_FAILURE_THRESHOLD - 1; i++) await send(start);
    state.hold = true;
    const slow = send(start); // in flight while the circuit is still closed
    while (held.length === 0) await new Promise((resolve) => setTimeout(resolve, 5));
    state.hold = false;
    await send(at(30_000)); // 5th failure: open until 30 s + cooldown
    held.forEach((release) => release());
    await slow; // late failure of a request that started at 0 s

    const afterOriginalWindow = await send(at(CIRCUIT_COOLDOWN_MS + 10_000));
    expect(afterOriginalWindow).toMatchObject({ error: "circuit open" });
  });

  it("keeps a circuit per endpoint, so another endpoint of the same tenant is unaffected", async () => {
    const failing = await switchableReceiver();
    const healthy = await switchableReceiver();
    healthy.state.healthy = true;
    const target = await seedDelivery(pool, failing.url);
    await openCircuit(target);
    const otherEndpointId = await addEndpoint(pool, target.tenantId, healthy.url);

    const other = await addDelivery(pool, { tenantId: target.tenantId, endpointId: otherEndpointId });
    const outcome = await deliver(pool, other.deliveryId, options(at(1000)));

    expect(outcome).toMatchObject({ kind: "attempted", succeeded: true, statusCode: 200 });
    expect(healthy.requests).toHaveLength(1);
  });
});
