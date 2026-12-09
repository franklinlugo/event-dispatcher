// Circuit breaker per endpoint. An endpoint that keeps failing (down, or hanging until the
// timeout) would otherwise hold worker slots on every attempt and delay deliveries to healthy
// endpoints, while we keep hammering a receiver that is trying to recover.
//
// - Closed: requests go out; consecutive failures are counted (any 2xx resets the count).
// - Open: after CIRCUIT_FAILURE_THRESHOLD failures in a row, attempts fail at once without HTTP
//   for CIRCUIT_COOLDOWN_MS. They are recorded and retried on the normal schedule, so a delivery
//   still dies after its last attempt; the breaker saves capacity, it does not extend retries.
// - Half-open: once the cooldown has passed, exactly one worker claims a trial request. Success
//   closes the circuit; failure opens it for another cooldown.
//
// The state lives in Postgres so every worker shares it and it survives restarts.
import type pg from "pg";
import { claimCircuitTrial } from "./queries.ts";

export const CIRCUIT_FAILURE_THRESHOLD = 5;
export const CIRCUIT_COOLDOWN_MS = 60_000;
export const CIRCUIT_OPEN_ERROR = "circuit open";

// Decides whether this attempt may call the endpoint.
export async function mayCallEndpoint(
  pool: pg.Pool,
  endpoint: { id: string; circuitOpenUntil: Date | null },
  now: Date,
): Promise<boolean> {
  if (endpoint.circuitOpenUntil === null) return true;
  if (endpoint.circuitOpenUntil > now) return false;
  // Half-open: the database picks the single trial. Claiming it re-arms the open window, so
  // every other worker keeps seeing the circuit open while the trial is in flight.
  return claimCircuitTrial(pool, endpoint.id, now, circuitReopensAt(now));
}

export function circuitReopensAt(now: Date): Date {
  return new Date(now.getTime() + CIRCUIT_COOLDOWN_MS);
}
