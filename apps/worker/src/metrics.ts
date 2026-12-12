// Delivery metrics for the worker, recorded once per attempt after its outcome is stored.
//
// - webhook_attempts_total{result}: succeeded, failed, or circuit_open (failed without calling
//   the endpoint). A rising failed rate is the first sign of a broken receiver or of our network.
// - webhook_request_duration_seconds{result}: only attempts that made a request; a circuit-open
//   attempt takes no time and would drag the percentiles down.
// - deliveries_dead_total: deliveries that ran out of attempts and went to the DLQ.
//
// Skipped deliveries (duplicates, already finished) are not attempts and are not counted.
//
// Every known series starts at 0. Prometheus computes rates from the increase between scrapes, so
// a series that first appears already at 20 shows no increase and those attempts are lost to rate().
import { Counter, Histogram, type Registry } from "prom-client";
import { CIRCUIT_OPEN_ERROR } from "./circuit-breaker.ts";
import type { DeliverOutcome } from "./deliver.ts";

// Upper bounds in seconds, up to the 10 s request timeout.
const BUCKETS = [0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10];

export interface WorkerMetrics {
  record(outcome: DeliverOutcome): void;
}

export function workerMetrics(registry: Registry): WorkerMetrics {
  const attempts = new Counter({
    name: "webhook_attempts_total",
    help: "Delivery attempts, by result: succeeded, failed, or circuit_open.",
    labelNames: ["result"],
    registers: [registry],
  });
  const duration = new Histogram({
    name: "webhook_request_duration_seconds",
    help: "Duration of webhook requests to endpoints, by result.",
    labelNames: ["result"],
    buckets: BUCKETS,
    registers: [registry],
  });
  for (const result of ["succeeded", "failed", "circuit_open"]) attempts.inc({ result }, 0);
  for (const result of ["succeeded", "failed"]) duration.zero({ result });

  const dead = new Counter({
    name: "deliveries_dead_total",
    help: "Deliveries that used all their attempts and went to the dead letter queue.",
    registers: [registry],
  });

  return {
    record(outcome) {
      if (outcome.kind === "skipped") return;
      if (outcome.error === CIRCUIT_OPEN_ERROR) {
        attempts.inc({ result: "circuit_open" });
      } else {
        const result = outcome.succeeded ? "succeeded" : "failed";
        attempts.inc({ result });
        duration.observe({ result }, outcome.durationMs / 1000);
      }
      if (outcome.status === "dead") dead.inc();
    },
  };
}
