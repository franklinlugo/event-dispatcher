import amqp from "amqplib";
import pg from "pg";
import { logLevelEnv, requiredEnv } from "@event-dispatcher/shared/config";
import { createLogger } from "@event-dispatcher/shared/logger";
import { runPublisher } from "./run-publisher.ts";
import { assertTopology, DELIVERIES_TOPOLOGY } from "@event-dispatcher/shared/topology";

const config = {
  databaseUrl: requiredEnv("DATABASE_URL"),
  rabbitmqUrl: requiredEnv("RABBITMQ_URL"),
  logLevel: logLevelEnv(),
  batchSize: 100,
  pollIntervalMs: 1000,
};

const logger = createLogger(config.logLevel);
const pool = new pg.Pool({ connectionString: config.databaseUrl });
// An idle client can fail (e.g. Postgres restarts); without this listener the process crashes.
pool.on("error", (error) => logger.error("idle database client error", { error: error.message }));

const connection = await amqp.connect(config.rabbitmqUrl);
const channel = await connection.createConfirmChannel();
await assertTopology(channel, DELIVERIES_TOPOLOGY);

// If the broker connection or channel is lost, exit and let the process supervisor restart us.
// Nothing is lost: unconfirmed rows are still pending in the outbox. Reconnecting in-process
// would be more code for the same guarantee.
const controller = new AbortController();
const exitUnlessShuttingDown = (what: string) => () => {
  if (controller.signal.aborted) return;
  logger.error(`${what} closed unexpectedly, exiting`);
  process.exit(1);
};
connection.on("error", (error: Error) => logger.error("broker connection error", { error: error.message }));
connection.on("close", exitUnlessShuttingDown("broker connection"));
channel.on("error", (error: Error) => logger.error("broker channel error", { error: error.message }));
channel.on("close", exitUnlessShuttingDown("broker channel"));

// On SIGTERM finish the current batch, then close the broker connection and the pool.
function shutdown(signal: string): void {
  logger.info("shutting down", { signal });
  controller.abort();
}
process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("SIGINT", () => shutdown("SIGINT"));

logger.info("publisher started", { exchange: DELIVERIES_TOPOLOGY.exchange, batchSize: config.batchSize });
await runPublisher({
  pool,
  channel,
  logger,
  exchange: DELIVERIES_TOPOLOGY.exchange,
  batchSize: config.batchSize,
  pollIntervalMs: config.pollIntervalMs,
  signal: controller.signal,
});
await connection.close();
await pool.end();
logger.info("publisher stopped");
