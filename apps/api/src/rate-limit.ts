// Rate limiting per tenant with a token bucket. Each tenant has a bucket of RATE_LIMIT_BURST
// tokens that refills at RATE_LIMIT_PER_SECOND; every request spends one, and a request that
// finds the bucket empty gets 429. Bursts up to the bucket size pass; the long-run average is
// capped at the refill rate. It protects the API, Postgres and the queues from one tenant
// flooding them (a client bug in a loop, or abuse) at the cost of every other tenant.
//
// The bucket lives in shared storage so every API instance sees the same one. Two stores
// implement it, to compare them (RATE_LIMITER picks one):
// - Postgres (here, the default): refill and spend happen in one conditional UPDATE. Postgres
//   locks the tenant row, re-evaluates the WHERE on the latest version, and only matches when a
//   token is left, so concurrent requests can never overspend.
// - Redis (rate-limit-redis.ts): the same algorithm in a Lua script, without a write to Postgres
//   on every publish.
import type { RequestHandler } from "express";
import type pg from "pg";
import type { Logger } from "@event-dispatcher/shared/logger";

export const RATE_LIMIT_BURST = 100;
export const RATE_LIMIT_PER_SECOND = 50;

// Tokens available at $2 (now): the stored tokens plus what refilled since the last request,
// capped at the bucket size. NULL columns mean a full bucket. GREATEST(0, ...) ignores a clock
// that is behind the last refill (another API instance with a clock ahead of ours).
const AVAILABLE_TOKENS = `
  CASE WHEN rate_limit_refilled_at IS NULL THEN $3::double precision
  ELSE LEAST(
    $3::double precision,
    rate_limit_tokens + GREATEST(0, EXTRACT(EPOCH FROM ($2::timestamptz - rate_limit_refilled_at))) * $4::double precision
  ) END`;

// Spends one token of a tenant's bucket. Resolves to null when it was spent, or to the seconds
// until one is available.
export type TokenBucket = (tenantId: string, now: Date) => Promise<number | null>;

// Retry-After has whole-second precision: at 50 tokens per second this is always 1.
export function retryAfterSeconds(available: number): number {
  return Math.max(1, Math.ceil((1 - available) / RATE_LIMIT_PER_SECOND));
}

export function postgresTokenBucket(pool: pg.Pool): TokenBucket {
  return (tenantId, now) => spendToken(pool, tenantId, now);
}

async function spendToken(pool: pg.Pool, tenantId: string, now: Date): Promise<number | null> {
  const params = [tenantId, now, RATE_LIMIT_BURST, RATE_LIMIT_PER_SECOND];
  const spent = await pool.query(
    `UPDATE tenants
     SET rate_limit_tokens = (${AVAILABLE_TOKENS}) - 1,
         rate_limit_refilled_at = GREATEST(rate_limit_refilled_at, $2::timestamptz)
     WHERE id = $1 AND (${AVAILABLE_TOKENS}) >= 1`,
    params,
  );
  if (spent.rowCount === 1) return null;

  const current = await pool.query<{ available: number }>(
    `SELECT (${AVAILABLE_TOKENS}) AS available FROM tenants WHERE id = $1`,
    params,
  );
  return retryAfterSeconds(current.rows[0]?.available ?? 0);
}

// Runs after authenticate (needs res.locals.tenantId) and before body validation, so invalid
// requests also spend tokens: otherwise they would be a free way to load the API.
export function rateLimit(bucket: TokenBucket, logger: Logger, now: () => Date): RequestHandler {
  return async (_req, res, next) => {
    const tenantId = res.locals.tenantId;
    const retryAfter = await bucket(tenantId, now());
    if (retryAfter === null) {
      next();
      return;
    }
    logger.warn("rate limited", { tenantId });
    res.set("Retry-After", String(retryAfter));
    res.status(429).json({ error: "rate_limited" });
  };
}
