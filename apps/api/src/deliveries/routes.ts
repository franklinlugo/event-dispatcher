import { Router } from "express";
import type pg from "pg";
import { z } from "zod";
import type { Logger } from "@event-dispatcher/shared/logger";
import { replayDelivery } from "./replay.ts";

const deliveryId = z.uuid();

// Not rate limited: only dead deliveries can be replayed, once each, so a client cannot use it to
// flood the queues.
export function deliveriesRouter(pool: pg.Pool, logger: Logger): Router {
  const router = Router();

  router.post("/:id/replay", async (req, res) => {
    // Unknown, malformed, and another tenant's ids all get the same 404.
    const id = deliveryId.safeParse(req.params.id);
    const result = id.success ? await replayDelivery(pool, res.locals.tenantId, id.data) : { outcome: "notFound" as const };

    switch (result.outcome) {
      case "notFound":
        res.status(404).json({ error: "not_found" });
        return;
      case "notDead":
        res.status(409).json({ error: "delivery_not_dead", status: result.status });
        return;
      case "endpointInactive":
        res.status(409).json({ error: "endpoint_inactive" });
        return;
      case "created":
        logger.info("delivery replay requested", {
          tenantId: result.tenantId,
          eventId: result.replay.eventId,
          deliveryId: result.replay.id,
          replayOf: result.replay.replayOf,
        });
        // 202, like POST /events: queued for delivery, not delivered yet.
        res.status(202).json(result.replay);
        return;
      case "existing":
        res.status(200).json(result.replay);
        return;
    }
  });

  return router;
}
