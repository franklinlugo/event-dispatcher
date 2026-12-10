// Validates a delivery.results message at the edge. We produce these messages ourselves, so an
// invalid one is a bug on our side: the consumer logs it and skips it instead of stopping.
import type { DeliveryResultMessage } from "@event-dispatcher/shared/messages";

const DELIVERY_STATUSES = ["succeeded", "retrying", "dead"] as const;
// tenantId and endpointId go into uuid columns: a malformed one would fail the insert on every
// redelivery and block its partition, so it is rejected here instead.
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export function parseResult(value: Buffer | null): DeliveryResultMessage | null {
  if (value === null) return null;
  let parsed: unknown;
  try {
    parsed = JSON.parse(value.toString());
  } catch {
    return null;
  }
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) return null;
  const m = parsed as Record<string, unknown>;

  const isString = (key: string) => typeof m[key] === "string";
  const isCount = (key: string) => typeof m[key] === "number" && Number.isInteger(m[key]) && (m[key] as number) >= 0;
  const status = DELIVERY_STATUSES.find((candidate) => candidate === m.deliveryStatus);
  if (
    !["resultId", "tenantId", "eventId", "deliveryId", "endpointId", "attemptedAt"].every(isString) ||
    !UUID.test(m.tenantId as string) ||
    !UUID.test(m.endpointId as string) ||
    !isCount("attemptNumber") ||
    !isCount("durationMs") ||
    typeof m.succeeded !== "boolean" ||
    !(m.statusCode === null || isCount("statusCode")) ||
    !(m.error === null || isString("error")) ||
    status === undefined ||
    Number.isNaN(Date.parse(m.attemptedAt as string))
  ) {
    return null;
  }

  return {
    resultId: m.resultId as string,
    tenantId: m.tenantId as string,
    eventId: m.eventId as string,
    deliveryId: m.deliveryId as string,
    endpointId: m.endpointId as string,
    attemptNumber: m.attemptNumber as number,
    succeeded: m.succeeded,
    statusCode: m.statusCode as number | null,
    durationMs: m.durationMs as number,
    error: m.error as string | null,
    deliveryStatus: status,
    attemptedAt: m.attemptedAt as string,
  };
}
