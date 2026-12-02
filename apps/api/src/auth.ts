import type { RequestHandler } from "express";
import type pg from "pg";
import { hashApiKey } from "./api-key.ts";

// Types res.locals.tenantId across the app (Express declaration merging).
declare global {
  namespace Express {
    interface Locals {
      tenantId: string;
    }
  }
}

// Resolves `Authorization: Bearer <api key>` to a tenant and stores its id in res.locals.
// Every query downstream filters by this tenant id; it is the only source of tenant identity.
export function authenticate(pool: pg.Pool): RequestHandler {
  return async (req, res, next) => {
    const header = req.get("authorization") ?? "";
    const [scheme, apiKey] = header.split(" ");
    if (scheme !== "Bearer" || !apiKey) {
      res.status(401).json({ error: "unauthorized" });
      return;
    }

    const result = await pool.query<{ id: string }>("SELECT id FROM tenants WHERE api_key_hash = $1", [
      hashApiKey(apiKey),
    ]);
    const tenant = result.rows[0];
    if (!tenant) {
      res.status(401).json({ error: "unauthorized" });
      return;
    }

    res.locals.tenantId = tenant.id;
    next();
  };
}
