import amqp from "amqplib";
import pg from "pg";
import { logLevelEnv, portEnv, requiredEnv } from "@event-dispatcher/shared/config";
import { createLogger } from "@event-dispatcher/shared/logger";
import { createRegistry, startMetricsServer } from "@event-dispatcher/shared/metrics";
import { assertTopology, DELIVERIES_TOPOLOGY, maxAttempts } from "@event-dispatcher/shared/topology";
import { startConsumer } from "./consumer.ts";
import { workerMetrics } from "./metrics.ts";

const config = {
  databaseUrl: requiredEnv("DATABASE_URL"),
  rabbitmqUrl: requiredEnv("RABBITMQ_URL"),
  logLevel: logLevelEnv(),
  metricsPort: portEnv("WORKER_METRICS_PORT", 9103),
  timeoutMs: 10_000,
  prefetch: 5, // per shard: 8 shards, up to 40 deliveries in flight per worker
};

const logger = createLogger(config.logLevel);
const pool = new pg.Pool({ connectionString: config.databaseUrl });
// An idle client can fail (e.g. Postgres restarts); without this listener the process crashes.
pool.on("error", (error) => logger.error("idle database client error", { error: error.message }));

const registry = createRegistry();
const metricsServer = await startMetricsServer(registry, config.metricsPort, logger);

const connection = await amqp.connect(config.rabbitmqUrl);
const channel = await connection.createConfirmChannel();
await assertTopology(channel, DELIVERIES_TOPOLOGY);

// Crash-only: on a lost broker connection or an error we cannot handle, exit and let the process
// supervisor restart us. Unacked messages go back to the queue, so nothing is lost.
let shuttingDown = false;
function exit(reason: string): void {
  if (shuttingDown) return;
  logger.error(`${reason}, exiting`);
  process.exit(1);
}
connection.on("error", (error: Error) => logger.error("broker connection error", { error: error.message }));
connection.on("close", () => exit("broker connection closed unexpectedly"));
channel.on("error", (error: Error) => logger.error("broker channel error", { error: error.message }));
channel.on("close", () => exit("broker channel closed unexpectedly"));

const consumer = await startConsumer({
  pool,
  channel,
  topology: DELIVERIES_TOPOLOGY,
  logger,
  timeoutMs: config.timeoutMs,
  prefetch: config.prefetch,
  random: Math.random,
  onFatal: () => exit("unrecoverable error while processing a delivery"),
  metrics: workerMetrics(registry),
});
logger.info("worker started", {
  shards: DELIVERIES_TOPOLOGY.shards.length,
  prefetch: config.prefetch,
  maxAttempts: maxAttempts(DELIVERIES_TOPOLOGY),
  metricsPort: config.metricsPort,
});

// On SIGTERM stop taking messages, finish the ones in progress, then close everything.
async function shutdown(signal: string): Promise<void> {
  if (shuttingDown) return;
  shuttingDown = true;
  logger.info("shutting down", { signal });
  await consumer.stop();
  await connection.close();
  metricsServer.close();
  await pool.end();
  logger.info("worker stopped");
}
process.on("SIGTERM", () => void shutdown("SIGTERM"));
process.on("SIGINT", () => void shutdown("SIGINT"));
