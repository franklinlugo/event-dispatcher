import { RETRY_JITTER } from "@event-dispatcher/shared/topology";

// Jitter for retry waits. Without it, every delivery that failed at the same moment (an endpoint
// that went down under 1000 events) would retry at the same moment too, and the herd would knock
// the endpoint over again as it recovers. Each wait is spread over ±20% of its base.
export const JITTER = RETRY_JITTER;

// `random` returns a value in [0, 1), like Math.random. Tests inject a fixed one.
export function retryDelayMs(baseMs: number, random: () => number = Math.random): number {
  const factor = 1 - JITTER + 2 * JITTER * random(); // in [0.8, 1.2)
  return Math.round(baseMs * factor);
}
