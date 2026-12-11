import express, { type Express } from "express";
import type pg from "pg";
import type { Logger } from "@event-dispatcher/shared/logger";
import { authenticate } from "./auth.ts";
import { deliveriesRouter } from "./deliveries/routes.ts";
import { endpointsRouter } from "./endpoints/routes.ts";
import { errorHandler } from "./errors.ts";
import { eventsRouter } from "./events/routes.ts";
import { rateLimit } from "./rate-limit.ts";

// Builds the Express app without listening, so tests can start it on a random port.
// `now` is the clock for rate limiting; tests inject one to control time.
export function createApp({
  pool,
  logger,
  now = () => new Date(),
}: {
  pool: pg.Pool;
  logger: Logger;
  now?: () => Date;
}): Express {
  const app = express();
  app.disable("x-powered-by");
  app.use(express.json({ limit: "256kb" }));

  app.use("/endpoints", authenticate(pool), endpointsRouter(pool));
  app.use("/deliveries", authenticate(pool), deliveriesRouter(pool, logger));
  // Only publishing is rate limited; reading history and managing endpoints are low-volume traffic.
  app.use("/events", authenticate(pool), eventsRouter(pool, logger, rateLimit(pool, logger, now)));

  app.use((_req, res) => {
    res.status(404).json({ error: "not_found" });
  });
  app.use(errorHandler(logger));
  return app;
}
