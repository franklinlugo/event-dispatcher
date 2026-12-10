import pg from "pg";
import { logLevelEnv, requiredEnv } from "@event-dispatcher/shared/config";
import { DELIVERY_RESULTS_PARTITIONS, ensureTopic, kafkaClient } from "@event-dispatcher/shared/kafka";
import { createLogger } from "@event-dispatcher/shared/logger";
import { DELIVERY_RESULTS_TOPIC } from "@event-dispatcher/shared/messages";
import { startMetricsConsumer } from "./consumer.ts";

const config = {
  databaseUrl: requiredEnv("DATABASE_URL"),
  kafkaBrokers: requiredEnv("KAFKA_BROKERS"),
  logLevel: logLevelEnv(),
  groupId: "metrics", // every metrics process joins this group and shares the partitions
};

const logger = createLogger(config.logLevel);
const pool = new pg.Pool({ connectionString: config.databaseUrl });
// An idle client can fail (e.g. Postgres restarts); without this listener the process crashes.
pool.on("error", (error) => logger.error("idle database client error", { error: error.message }));

const kafka = kafkaClient(config.kafkaBrokers, "metrics");
// The publisher creates the topic too; whichever starts first does it.
const admin = kafka.admin();
await admin.connect();
await ensureTopic(admin, DELIVERY_RESULTS_TOPIC, DELIVERY_RESULTS_PARTITIONS);
await admin.disconnect();

const consumer = await startMetricsConsumer({ kafka, pool, logger, topic: DELIVERY_RESULTS_TOPIC, groupId: config.groupId });
logger.info("metrics consumer started", { topic: DELIVERY_RESULTS_TOPIC, groupId: config.groupId });

// On SIGTERM leave the group (its partitions move to the other members) and close the pool.
let stopping = false;
async function shutdown(signal: string): Promise<void> {
  if (stopping) return;
  stopping = true;
  logger.info("shutting down", { signal });
  await consumer.stop();
  await pool.end();
  logger.info("metrics consumer stopped");
}
process.on("SIGTERM", () => void shutdown("SIGTERM"));
process.on("SIGINT", () => void shutdown("SIGINT"));
