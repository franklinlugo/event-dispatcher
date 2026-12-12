// Prometheus metrics: each process keeps its numbers in a registry and serves them at
// GET /metrics on its own internal port; Prometheus scrapes (pulls) that page every few seconds.
//
// The port is separate from the API's public port: metrics describe internals (queue backlog,
// error rates) and are meant for the monitoring network, not for tenants.
//
// Labels stay low-cardinality (route, result, table). Every label combination is its own time
// series, so a label like tenantId would create one series per tenant and exhaust Prometheus.
// Per-tenant numbers live in Postgres (endpoint_metrics_hourly).
import http from "node:http";
import { collectDefaultMetrics, Registry } from "prom-client";
import type { Logger } from "./logger.ts";

// A registry with the standard process metrics (CPU, memory, event loop lag, GC).
export function createRegistry(): Registry {
  const registry = new Registry();
  collectDefaultMetrics({ register: registry });
  return registry;
}

// Resolves once the server listens; rejects if it cannot (e.g. the port is taken), so a process
// started with a wrong METRICS_PORT fails fast instead of running unobserved.
export function startMetricsServer(registry: Registry, port: number, logger: Logger): Promise<http.Server> {
  const server = http.createServer((req, res) => {
    if (req.method !== "GET" || req.url !== "/metrics") {
      res.writeHead(404).end();
      return;
    }
    registry.metrics().then(
      (body) => res.writeHead(200, { "content-type": registry.contentType }).end(body),
      (error: unknown) => {
        logger.error("collecting metrics failed", { error: error instanceof Error ? error.message : String(error) });
        res.writeHead(500).end();
      },
    );
  });
  return new Promise((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, () => {
      server.off("error", reject);
      resolve(server);
    });
  });
}
