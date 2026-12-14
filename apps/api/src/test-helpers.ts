// Helpers for API integration tests: a real Express server on a random port, backed by the
// test database, with a logger that records entries so tests can assert on them.
import type { Server } from "node:http";
import type { AddressInfo } from "node:net";
import pg from "pg";
import { Registry } from "prom-client";
import { requiredEnv } from "@event-dispatcher/shared/config";
import { testDatabaseUrl } from "@event-dispatcher/shared/db/test-database";
import type { LogContext, Logger, LogLevel } from "@event-dispatcher/shared/logger";
import { generateApiKey, hashApiKey } from "./api-key.ts";
import { createApp } from "./app.ts";
import { postgresTokenBucket } from "./rate-limit.ts";
import { connectRedis, redisTokenBucket, type RedisClient } from "./rate-limit-redis.ts";

export type RateLimiter = "postgres" | "redis";

export interface LogEntry {
  level: LogLevel;
  msg: string;
  context: LogContext;
}

export interface TestApi {
  pool: pg.Pool;
  // The Redis client behind rate limiting when started with rateLimiter "redis".
  redis: RedisClient | null;
  logs: LogEntry[];
  // The app's clock: real time while `now` is null; set it to freeze or move time in a test.
  clock: { now: Date | null };
  // The app's metrics in the Prometheus text format, as GET /metrics would serve them.
  metrics(): Promise<string>;
  request(
    path: string,
    init?: { apiKey?: string; method?: string; body?: unknown; headers?: Record<string, string> },
  ): Promise<Response>;
  close(): Promise<void>;
}

// Rate limit buckets live in Postgres unless `rateLimiter` is "redis" (REDIS_URL must be set).
export async function startTestApi({ rateLimiter = "postgres" }: { rateLimiter?: RateLimiter } = {}): Promise<TestApi> {
  const pool = new pg.Pool({ connectionString: testDatabaseUrl() });
  const logs: LogEntry[] = [];
  const record =
    (level: LogLevel) =>
    (msg: string, context: LogContext = {}) => {
      logs.push({ level, msg, context });
    };
  const logger: Logger = { debug: record("debug"), info: record("info"), warn: record("warn"), error: record("error") };

  const clock: TestApi["clock"] = { now: null };
  const registry = new Registry();
  const redis = rateLimiter === "redis" ? connectRedis(requiredEnv("REDIS_URL"), logger) : null;
  if (redis) await waitUntilReady(redis);
  const tokenBucket = redis ? redisTokenBucket(redis, logger) : postgresTokenBucket(pool);
  const server: Server = createApp({ pool, logger, registry, tokenBucket, now: () => clock.now ?? new Date() }).listen(0);
  await new Promise<void>((resolve) => server.once("listening", () => resolve()));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  return {
    pool,
    redis,
    logs,
    clock,
    metrics: () => registry.metrics(),
    request(path, init = {}) {
      const headers: Record<string, string> = { "content-type": "application/json", ...init.headers };
      if (init.apiKey) headers["authorization"] = `Bearer ${init.apiKey}`;
      // Strings are sent as-is so tests can send malformed JSON; anything else is serialized.
      const body = init.body === undefined ? null : typeof init.body === "string" ? init.body : JSON.stringify(init.body);
      return fetch(`${baseUrl}${path}`, { method: init.method ?? "GET", headers, body });
    },
    async close() {
      await new Promise<void>((resolve) => server.close(() => resolve()));
      if (redis?.isOpen) redis.destroy();
      await pool.end();
    },
  };
}

// connectRedis does not wait for the connection; tests do, so the first request is limited.
async function waitUntilReady(redis: RedisClient): Promise<void> {
  for (let attempt = 0; attempt < 50 && !redis.isReady; attempt++) {
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  if (!redis.isReady) throw new Error("Redis is not reachable at REDIS_URL; run npm run infra:up");
}

export async function resetDatabase(pool: pg.Pool): Promise<void> {
  await pool.query(
    "TRUNCATE tenants, endpoints, events, deliveries, delivery_attempts, outbox, result_outbox RESTART IDENTITY CASCADE",
  );
}

export async function createTenant(pool: pg.Pool, name: string): Promise<{ id: string; apiKey: string }> {
  const apiKey = generateApiKey();
  const result = await pool.query<{ id: string }>(
    "INSERT INTO tenants (name, api_key_hash) VALUES ($1, $2) RETURNING id",
    [name, hashApiKey(apiKey)],
  );
  return { id: result.rows[0]?.id ?? "", apiKey };
}

export async function countRows(pool: pg.Pool, table: "endpoints" | "events" | "deliveries" | "outbox"): Promise<number> {
  const result = await pool.query<{ count: string }>(`SELECT count(*) FROM ${table}`);
  return Number(result.rows[0]?.count);
}
