import express, { type Express } from "express";
import type pg from "pg";
import type { Logger } from "@event-dispatcher/shared/logger";
import { authenticate } from "./auth.ts";
import { endpointsRouter } from "./endpoints/routes.ts";
import { errorHandler } from "./errors.ts";
import { eventsRouter } from "./events/routes.ts";

// Builds the Express app without listening, so tests can start it on a random port.
export function createApp({ pool, logger }: { pool: pg.Pool; logger: Logger }): Express {
  const app = express();
  app.disable("x-powered-by");
  app.use(express.json({ limit: "256kb" }));

  app.use("/endpoints", authenticate(pool), endpointsRouter(pool));
  app.use("/events", authenticate(pool), eventsRouter(pool, logger));

  app.use((_req, res) => {
    res.status(404).json({ error: "not_found" });
  });
  app.use(errorHandler(logger));
  return app;
}
