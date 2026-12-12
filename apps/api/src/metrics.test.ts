import { randomUUID } from "node:crypto";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { createTenant, resetDatabase, startTestApi, type TestApi } from "./test-helpers.ts";

// A fresh API per test, so every counter starts at zero.
let api: TestApi;

beforeEach(async () => {
  api = await startTestApi();
  await resetDatabase(api.pool);
});

afterEach(async () => {
  await api.close();
});

const DURATION_COUNT = "http_request_duration_seconds_count";

describe("HTTP metrics", () => {
  it("counts requests by method, route and status code", async () => {
    const { apiKey } = await createTenant(api.pool, "shop");

    await api.request("/events", { apiKey, method: "POST", body: { type: "order.paid", payload: { orderId: 1 } } });
    await api.request("/events", { apiKey, method: "POST", body: { type: "order.paid", payload: { orderId: 2 } } });
    await api.request("/events", { apiKey, method: "POST", body: { type: "" } });

    const text = await api.metrics();
    expect(text).toContain(`${DURATION_COUNT}{method="POST",route="/events",status_code="202"} 2`);
    expect(text).toContain(`${DURATION_COUNT}{method="POST",route="/events",status_code="400"} 1`);
  });

  it("labels a request by its route pattern, never by the ids in its path", async () => {
    const { apiKey } = await createTenant(api.pool, "shop");

    await api.request(`/events/${randomUUID()}`, { apiKey });
    await api.request(`/events/${randomUUID()}`, { apiKey });

    const text = await api.metrics();
    expect(text).toContain(`${DURATION_COUNT}{method="GET",route="/events/:id",status_code="404"} 2`);
  });

  it("labels a request rejected by authentication with the path it was mounted on", async () => {
    await api.request("/events", { apiKey: "wrong-key" });

    expect(await api.metrics()).toContain(`${DURATION_COUNT}{method="GET",route="/events",status_code="401"} 1`);
  });

  it("puts every unknown path under a single label", async () => {
    await api.request("/no-such-path");
    await api.request(`/${randomUUID()}`);

    expect(await api.metrics()).toContain(`${DURATION_COUNT}{method="GET",route="unmatched",status_code="404"} 2`);
  });

  it("records how long each request took", async () => {
    await api.request("/no-such-path");

    const text = await api.metrics();
    expect(text).toMatch(/http_request_duration_seconds_bucket\{le="\+Inf",method="GET",route="unmatched",status_code="404"\} 1/);
    expect(text).toMatch(/http_request_duration_seconds_sum\{method="GET",route="unmatched",status_code="404"\} \d/);
  });
});
