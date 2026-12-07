import { describe, expect, it } from "vitest";
import { JITTER, retryDelayMs } from "./backoff.ts";

describe("retryDelayMs", () => {
  it.each([
    [0, 8_000], // lowest random value: 20% below the base
    [0.5, 10_000], // middle: exactly the base
    [0.999, 11_996], // highest random value: almost 20% above
  ])("with random() = %s waits %s ms for a 10 s base delay", (random, expected) => {
    expect(retryDelayMs(10_000, () => random)).toBe(expected);
  });

  it("stays within ±20% of the base with the real random source", () => {
    expect(JITTER).toBe(0.2);
    for (let i = 0; i < 1_000; i++) {
      const delay = retryDelayMs(60_000);
      expect(delay).toBeGreaterThanOrEqual(48_000);
      expect(delay).toBeLessThanOrEqual(72_000);
    }
  });

  it("spreads retries that fail at the same moment", () => {
    const delays = new Set(Array.from({ length: 100 }, () => retryDelayMs(10_000)));

    expect(delays.size).toBeGreaterThan(50);
  });
});
