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

export function eventsRouter(pool: pg.Pool, logger: Logger): Router {
  const router = Router();

  router.post("/", async (req, res) => {
    const parsed = createEventBody.safeParse(req.body);
    if (!parsed.success) {
      sendInvalidRequest(res, parsed.error);
      return;
    }

    const tenantId = res.locals.tenantId;
    const event = await createEvent(pool, { tenantId, ...parsed.data });
    logger.info("event accepted", { tenantId, eventId: event.id, type: event.type, deliveries: event.deliveries });
    // 202, not 201: the event is stored and queued for delivery, not delivered yet.
    res.status(202).json(event);
  });

  return router;
}
