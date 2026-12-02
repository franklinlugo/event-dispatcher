import pg from "pg";
import { logLevelEnv, portEnv, requiredEnv } from "@event-dispatcher/shared/config";
import { createLogger } from "@event-dispatcher/shared/logger";
import { createApp } from "./app.ts";

const config = {
  databaseUrl: requiredEnv("DATABASE_URL"),
  port: portEnv("API_PORT", 3000),
  logLevel: logLevelEnv(),
};

const logger = createLogger(config.logLevel);
const pool = new pg.Pool({ connectionString: config.databaseUrl });
// An idle client can fail (e.g. Postgres restarts); without this listener the process crashes.
pool.on("error", (error) => logger.error("idle database client error", { error: error.message }));

const server = createApp({ pool, logger }).listen(config.port, () => {
  logger.info("api listening", { port: config.port });
});

// On SIGTERM (docker stop, deploys) stop accepting connections, let in-flight requests
// finish, then close the pool. Killing mid-request could leave a client without a response.
function shutdown(signal: string): void {
  logger.info("shutting down", { signal });
  server.close(() => {
    pool.end().finally(() => process.exit(0));
  });
}
process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("SIGINT", () => shutdown("SIGINT"));
