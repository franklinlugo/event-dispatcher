import pg from "pg";
import { choiceEnv, logLevelEnv, portEnv, requiredEnv } from "@event-dispatcher/shared/config";
import { createLogger } from "@event-dispatcher/shared/logger";
import { createRegistry, startMetricsServer } from "@event-dispatcher/shared/metrics";
import { createApp } from "./app.ts";
import { postgresTokenBucket } from "./rate-limit.ts";
import { connectRedis, redisTokenBucket } from "./rate-limit-redis.ts";

const config = {
  databaseUrl: requiredEnv("DATABASE_URL"),
  port: portEnv("API_PORT", 3000),
  metricsPort: portEnv("API_METRICS_PORT", 9101),
  logLevel: logLevelEnv(),
  // Where rate limit buckets live; REDIS_URL is only needed for "redis".
  rateLimiter: choiceEnv("RATE_LIMITER", ["postgres", "redis"], "postgres"),
};
const redisUrl = config.rateLimiter === "redis" ? requiredEnv("REDIS_URL") : null;

const logger = createLogger(config.logLevel);
const pool = new pg.Pool({ connectionString: config.databaseUrl });
// An idle client can fail (e.g. Postgres restarts); without this listener the process crashes.
pool.on("error", (error) => logger.error("idle database client error", { error: error.message }));

const redis = redisUrl ? connectRedis(redisUrl, logger) : null;
const tokenBucket = redis ? redisTokenBucket(redis, logger) : postgresTokenBucket(pool);

const registry = createRegistry();
const metricsServer = await startMetricsServer(registry, config.metricsPort, logger);
logger.info("metrics listening", { port: config.metricsPort });

const server = createApp({ pool, logger, registry, tokenBucket }).listen(config.port, () => {
  logger.info("api listening", { port: config.port, rateLimiter: config.rateLimiter });
});

// On SIGTERM (docker stop, deploys) stop accepting connections, let in-flight requests
// finish, then close the metrics server, Redis and the pool. Killing mid-request could leave a client
// without a response.
function shutdown(signal: string): void {
  logger.info("shutting down", { signal });
  server.close(() => {
    metricsServer.close();
    redis?.destroy();
    pool.end().finally(() => process.exit(0));
  });
}
process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("SIGINT", () => shutdown("SIGINT"));
