import { Router, type RequestHandler } from "express";
import type pg from "pg";
import { z } from "zod";
import type { Logger } from "@event-dispatcher/shared/logger";
import { sendInvalidRequest } from "../errors.ts";
import { createEvent } from "./create-event.ts";
import { decodeCursor, encodeCursor } from "./cursor.ts";
import { findEventHistory, listEvents } from "./queries.ts";

const createEventBody = z.object({
  type: z.string().trim().min(1).max(100),
  payload: z.record(z.string(), z.unknown()),
});

// Optional. A client that sends the same key again gets the original event back instead of a
// duplicate. Keys are scoped to the tenant and never expire.
const idempotencyKeyHeader = z.object({
  "idempotency-key": z.string().min(1).max(255).optional(),
});

const listEventsQuery = z.object({
  limit: z.coerce.number().int().min(1).max(100).default(50),
  cursor: z
    .string()
    .optional()
    .transform((value, ctx) => {
      if (value === undefined) return null;
      const cursor = decodeCursor(value);
      if (!cursor) {
        ctx.addIssue({ code: "custom", message: "Invalid cursor" });
        return z.NEVER;
      }
      return cursor;
    }),
});

const eventId = z.uuid();

// `limitPublishing` guards POST only: reading the history must not spend the publishing budget.
export function eventsRouter(pool: pg.Pool, logger: Logger, limitPublishing: RequestHandler): Router {
  const router = Router();

  router.get("/", async (req, res) => {
    const query = listEventsQuery.safeParse(req.query);
    if (!query.success) {
      sendInvalidRequest(res, query.error);
      return;
    }
    // One extra row tells whether another page exists, without a count query.
    const rows = await listEvents(pool, {
      tenantId: res.locals.tenantId,
      limit: query.data.limit + 1,
      after: query.data.cursor,
    });
    const page = rows.slice(0, query.data.limit);
    const last = page.at(-1);
    res.json({
      data: page.map(({ id, type, createdAt }) => ({ id, type, createdAt })),
      nextCursor: rows.length > query.data.limit && last ? encodeCursor(last.cursor) : null,
    });
  });

  router.get("/:id", async (req, res) => {
    // Unknown, malformed, and another tenant's ids all get the same 404, so the answer never
    // reveals that an id exists.
    const id = eventId.safeParse(req.params.id);
    const history = id.success ? await findEventHistory(pool, res.locals.tenantId, id.data) : null;
    if (!history) {
      res.status(404).json({ error: "not_found" });
      return;
    }
    res.json(history);
  });

  router.post("/", limitPublishing, async (req, res) => {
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
