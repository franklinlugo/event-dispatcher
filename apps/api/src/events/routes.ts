import { Router } from "express";
import type pg from "pg";
import { z } from "zod";
import type { Logger } from "@event-dispatcher/shared/logger";
import { sendInvalidRequest } from "../errors.ts";
import { createEvent } from "./create-event.ts";

const createEventBody = z.object({
  type: z.string().trim().min(1).max(100),
  payload: z.record(z.string(), z.unknown()),
});

// Optional. A client that sends the same key again gets the original event back instead of a
// duplicate. Keys are scoped to the tenant and never expire.
const idempotencyKeyHeader = z.object({
  "idempotency-key": z.string().min(1).max(255).optional(),
});

export function eventsRouter(pool: pg.Pool, logger: Logger): Router {
  const router = Router();

  router.post("/", async (req, res) => {
    const parsed = createEventBody.safeParse(req.body);
    if (!parsed.success) {
      sendInvalidRequest(res, parsed.error);
      return;
    }

    const headers = idempotencyKeyHeader.safeParse({ "idempotency-key": req.get("idempotency-key") });
    if (!headers.success) {
      sendInvalidRequest(res, headers.error);
      return;
    }

    const tenantId = res.locals.tenantId;
    const result = await createEvent(pool, {
      tenantId,
      ...parsed.data,
      idempotencyKey: headers.data["idempotency-key"] ?? null,
    });

    if (result.outcome === "keyReused") {
      logger.warn("idempotency key reused with a different request", { tenantId, eventId: result.existingEventId });
      res.status(422).json({ error: "idempotency_key_reused" });
      return;
    }

    const { event } = result;
    if (result.outcome === "replayed") {
      logger.info("event replayed", { tenantId, eventId: event.id });
      res.set("Idempotent-Replayed", "true");
    } else {
      logger.info("event accepted", { tenantId, eventId: event.id, type: event.type, deliveries: event.deliveries });
    }
    // 202, not 201: the event is stored and queued for delivery, not delivered yet.
    res.status(202).json(event);
  });

  return router;
}
