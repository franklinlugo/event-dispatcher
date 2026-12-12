import { Registry } from "prom-client";
import { describe, expect, it } from "vitest";
import { workerMetrics } from "./metrics.ts";

describe("worker metrics", () => {
  // Prometheus computes rates from the increase between scrapes. A series that first appears
  // already at 20 shows no increase, so those 20 attempts would never reach rate() or the
  // dashboard. Starting every known series at 0 makes the first increase visible.
  it("exposes every attempt result at zero before the first attempt", async () => {
    const registry = new Registry();
    workerMetrics(registry);

    const text = await registry.metrics();

    for (const result of ["succeeded", "failed", "circuit_open"]) {
      expect(text).toContain(`webhook_attempts_total{result="${result}"} 0`);
    }
    for (const result of ["succeeded", "failed"]) {
      expect(text).toContain(`webhook_request_duration_seconds_count{result="${result}"} 0`);
    }
    expect(text).toContain("deliveries_dead_total 0");
  });
});
