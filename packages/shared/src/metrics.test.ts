import type { Server } from "node:http";
import type { AddressInfo } from "node:net";
import { Counter, Gauge, Registry } from "prom-client";
import { afterEach, describe, expect, it } from "vitest";
import type { Logger, LogLevel } from "./logger.ts";
import { createRegistry, startMetricsServer } from "./metrics.ts";

const servers: Server[] = [];

function recordingLogger() {
  const entries: { level: LogLevel; msg: string }[] = [];
  const record = (level: LogLevel) => (msg: string) => {
    entries.push({ level, msg });
  };
  const logger: Logger = { debug: record("debug"), info: record("info"), warn: record("warn"), error: record("error") };
  return { entries, logger };
}

async function start(registry: Registry, logger: Logger = recordingLogger().logger): Promise<string> {
  const server = await startMetricsServer(registry, 0, logger);
  servers.push(server);
  return `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
}

afterEach(async () => {
  for (const server of servers.splice(0)) await new Promise((resolve) => server.close(resolve));
});

describe("metrics server", () => {
  it("serves the registry in the Prometheus text format at /metrics", async () => {
    const registry = new Registry();
    new Counter({ name: "test_things_total", help: "Things.", registers: [registry] }).inc(3);
    const baseUrl = await start(registry);

    const response = await fetch(`${baseUrl}/metrics`);

    expect(response.status).toBe(200);
    expect(response.headers.get("content-type")).toContain("text/plain");
    expect(await response.text()).toContain("test_things_total 3");
  });

  it("answers 404 for any other path", async () => {
    const baseUrl = await start(new Registry());

    const response = await fetch(`${baseUrl}/other`);

    expect(response.status).toBe(404);
  });

  it("answers 500 and logs the error when collecting a metric fails", async () => {
    const registry = new Registry();
    new Gauge({
      name: "test_broken",
      help: "Always fails.",
      registers: [registry],
      collect() {
        throw new Error("boom");
      },
    });
    const { entries, logger } = recordingLogger();
    const baseUrl = await start(registry, logger);

    const response = await fetch(`${baseUrl}/metrics`);

    expect(response.status).toBe(500);
    expect(entries).toContainEqual({ level: "error", msg: "collecting metrics failed" });
  });

  it("fails to start when the port is taken", async () => {
    const taken = await startMetricsServer(new Registry(), 0, recordingLogger().logger);
    servers.push(taken);

    await expect(
      startMetricsServer(new Registry(), (taken.address() as AddressInfo).port, recordingLogger().logger),
    ).rejects.toThrow(/EADDRINUSE/);
  });
});

describe("createRegistry", () => {
  it("includes the process metrics (CPU, memory, event loop)", async () => {
    const text = await createRegistry().metrics();

    expect(text).toContain("process_cpu_user_seconds_total");
    expect(text).toContain("nodejs_eventloop_lag_seconds");
  });
});
