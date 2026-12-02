import { Router } from "express";
import type pg from "pg";
import { z } from "zod";
import { generateSigningSecret } from "../api-key.ts";
import { sendInvalidRequest } from "../errors.ts";
import { findEndpoint, insertEndpoint, listEndpoints } from "./queries.ts";

const createEndpointBody = z.object({
  url: z.url({ protocol: /^https?$/ }).max(2048),
  eventTypes: z.array(z.string().trim().min(1).max(100)).min(1).max(50),
});

const endpointId = z.uuid();

export function endpointsRouter(pool: pg.Pool): Router {
  const router = Router();

  router.post("/", async (req, res) => {
    const parsed = createEndpointBody.safeParse(req.body);
    if (!parsed.success) {
      sendInvalidRequest(res, parsed.error);
      return;
    }

    const secret = generateSigningSecret();
    const endpoint = await insertEndpoint(pool, { tenantId: res.locals.tenantId, ...parsed.data, secret });
    // The secret is returned only here, at creation. Reads never include it.
    res.status(201).json({ ...endpoint, secret });
  });

  router.get("/", async (_req, res) => {
    const endpoints = await listEndpoints(pool, res.locals.tenantId);
    res.json({ data: endpoints });
  });

  router.get("/:id", async (req, res) => {
    // A malformed id cannot match any row; answer like any other unknown id.
    const id = endpointId.safeParse(req.params.id);
    const endpoint = id.success ? await findEndpoint(pool, res.locals.tenantId, id.data) : undefined;
    if (!endpoint) {
      res.status(404).json({ error: "not_found" });
      return;
    }
    res.json(endpoint);
  });

  return router;
}
