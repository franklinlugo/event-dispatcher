import amqp from "amqplib";
import pg from "pg";
import { logLevelEnv, portEnv, requiredEnv } from "@event-dispatcher/shared/config";
import { DELIVERY_RESULTS_PARTITIONS, ensureTopic, kafkaClient } from "@event-dispatcher/shared/kafka";
import { createLogger } from "@event-dispatcher/shared/logger";
import { createRegistry, startMetricsServer } from "@event-dispatcher/shared/metrics";
import { DELIVERY_RESULTS_TOPIC } from "@event-dispatcher/shared/messages";
import { assertTopology, DELIVERIES_TOPOLOGY } from "@event-dispatcher/shared/topology";
import { outboxMetrics } from "./metrics.ts";
import { publishBatch } from "./publish-batch.ts";
import { relayResults, resultProducer } from "./relay-results.ts";
import { runPollingLoop } from "./run-publisher.ts";

const config = {
  databaseUrl: requiredEnv("DATABASE_URL"),
  rabbitmqUrl: requiredEnv("RABBITMQ_URL"),
  kafkaBrokers: requiredEnv("KAFKA_BROKERS"),
  logLevel: logLevelEnv(),
  metricsPort: portEnv("PUBLISHER_METRICS_PORT", 9102),
  batchSize: 100,
  pollIntervalMs: 1000,
  // How long Kafka may take to store a batch before it fails and its rows are retried.
  kafkaMessageTimeoutMs: 30_000,
};

const logger = createLogger(config.logLevel);
const pool = new pg.Pool({ connectionString: config.databaseUrl });
// An idle client can fail (e.g. Postgres restarts); without this listener the process crashes.
pool.on("error", (error) => logger.error("idle database client error", { error: error.message }));

const registry = createRegistry();
outboxMetrics(registry, pool, logger);
const metricsServer = await startMetricsServer(registry, config.metricsPort, logger);

const connection = await amqp.connect(config.rabbitmqUrl);
const channel = await connection.createConfirmChannel();
await assertTopology(channel, DELIVERIES_TOPOLOGY);

// The Kafka client reconnects on its own; while Kafka is down, result batches fail and their
// rows stay pending in result_outbox. Only the RabbitMQ side exits on a lost connection.
const kafka = kafkaClient(config.kafkaBrokers, "publisher");
const admin = kafka.admin();
await admin.connect();
await ensureTopic(admin, DELIVERY_RESULTS_TOPIC, DELIVERY_RESULTS_PARTITIONS);
await admin.disconnect();
const producer = resultProducer(kafka, { messageTimeoutMs: config.kafkaMessageTimeoutMs });
await producer.connect();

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

// On SIGTERM finish the current batches, then close the broker connections, the metrics server
// and the pool.
function shutdown(signal: string): void {
  logger.info("shutting down", { signal });
  controller.abort();
}
process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("SIGINT", () => shutdown("SIGINT"));

logger.info("publisher started", {
  exchange: DELIVERIES_TOPOLOGY.exchange,
  resultsTopic: DELIVERY_RESULTS_TOPIC,
  batchSize: config.batchSize,
  metricsPort: config.metricsPort,
});
const loop = { logger, batchSize: config.batchSize, pollIntervalMs: config.pollIntervalMs, signal: controller.signal };
await Promise.all([
  runPollingLoop({
    ...loop,
    name: "outbox",
    runBatch: () => publishBatch(pool, channel, { exchange: DELIVERIES_TOPOLOGY.exchange, batchSize: config.batchSize }),
  }),
  runPollingLoop({
    ...loop,
    name: "result outbox",
    runBatch: () => relayResults(pool, producer, { batchSize: config.batchSize }),
  }),
]);
await producer.disconnect();
await connection.close();
metricsServer.close();
await pool.end();
logger.info("publisher stopped");
