// The token bucket of rate-limit.ts, stored in Redis instead of Postgres. A Lua script reads the
// bucket, refills it, spends a token and writes it back. Redis runs a script start to finish
// without interleaving other commands, so concurrent requests can never overspend: the same
// guarantee the Postgres row lock gives, without a write to Postgres on every publish.
//
// Fail open: when Redis is unreachable the request goes through, with a warning. The limiter
// protects the API; it is not part of publishing, so losing it must not stop every tenant from
// publishing. While Redis is down nothing limits a tenant.
import { createClient } from "redis";
import type { Logger } from "@event-dispatcher/shared/logger";
import { RATE_LIMIT_BURST, RATE_LIMIT_PER_SECOND, retryAfterSeconds, type TokenBucket } from "./rate-limit.ts";

// disableOfflineQueue rejects commands while disconnected instead of holding them, so a request
// never waits for Redis to come back.
function createRedisClient(url: string) {
  return createClient({
    url,
    disableOfflineQueue: true,
    socket: { reconnectStrategy: (retries) => Math.min(retries * 200, 5_000) },
  });
}

export type RedisClient = ReturnType<typeof createRedisClient>;

// A bucket untouched this long is deleted. It is full long before (100 tokens at 50 per second
// refill in 2 s), and a missing bucket counts as a full one, so expiring it changes nothing.
const BUCKET_TTL_MS = 60_000;

// KEYS[1]: the bucket. ARGV: now (ms), burst, tokens per second, TTL (ms).
// Returns {1, tokens left} when a token was spent, {0, tokens available} otherwise. Tokens are
// fractional, so they travel as strings: Redis truncates Lua numbers to integers in replies.
// math.max(0, ...) ignores a clock that is behind the last refill (another API instance).
const SPEND_TOKEN_SCRIPT = `
local bucket = redis.call('HMGET', KEYS[1], 'tokens', 'refilled_at')
local now = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local tokens = burst
local refilled_at = now
if bucket[1] then
  local last = tonumber(bucket[2])
  tokens = math.min(burst, tonumber(bucket[1]) + math.max(0, now - last) * tonumber(ARGV[3]) / 1000)
  refilled_at = math.max(last, now)
end
if tokens < 1 then
  return {0, tostring(tokens)}
end
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens - 1), 'refilled_at', tostring(refilled_at))
redis.call('PEXPIRE', KEYS[1], ARGV[4])
return {1, tostring(tokens - 1)}
`;

// Creates the client and starts connecting without waiting: the API serves requests (failing
// open) while Redis is unreachable, and the client keeps reconnecting in the background.
export function connectRedis(url: string, logger: Logger): RedisClient {
  const client = createRedisClient(url);
  // Without a listener, a connection error crashes the process.
  client.on("error", (error: unknown) => {
    logger.warn("redis connection error", { error: error instanceof Error ? error.message : String(error) });
  });
  client.connect().catch(() => {
    // connect() only rejects when the client is closed first; errors are reported above.
  });
  return client;
}

export function redisTokenBucket(client: RedisClient, logger: Logger): TokenBucket {
  return async (tenantId, now) => {
    let reply: unknown;
    try {
      reply = await client.eval(SPEND_TOKEN_SCRIPT, {
        keys: [`rate_limit:${tenantId}`],
        arguments: [String(now.getTime()), String(RATE_LIMIT_BURST), String(RATE_LIMIT_PER_SECOND), String(BUCKET_TTL_MS)],
      });
    } catch (error) {
      logger.warn("rate limiter unavailable, allowing request", {
        tenantId,
        error: error instanceof Error ? error.message : String(error),
      });
      return null;
    }
    const [spent, tokens] = parseReply(reply);
    return spent ? null : retryAfterSeconds(tokens);
  };
}

function parseReply(reply: unknown): [boolean, number] {
  if (Array.isArray(reply) && reply.length === 2 && typeof reply[0] === "number" && typeof reply[1] === "string") {
    return [reply[0] === 1, Number(reply[1])];
  }
  throw new Error(`Unexpected reply from the rate limit script: ${JSON.stringify(reply)}`);
}
