// Manual replay of a dead delivery. The replay starts in Postgres, not in the dead letter queue:
// a new delivery row (replay_of = the dead one) and its outbox message are written in one
// transaction, so the publisher queues it like any other delivery, or nothing is written at all.
//
// The worker sends the replay with the same webhook-id (the event id) and the endpoint's current
// URL and secret. A receiver that did process the original (it answered after our timeout)
// recognizes the id and drops the duplicate.
import type pg from "pg";
import { withTransaction } from "@event-dispatcher/shared/db/transaction";
import { insertOutboxMessages } from "../events/queries.ts";
import { findReplayOf, findReplayTarget, insertReplay, type ReplayDelivery } from "./queries.ts";

export type ReplayResult =
  | { outcome: "created" | "existing"; replay: ReplayDelivery; tenantId: string }
  | { outcome: "notFound" }
  | { outcome: "notDead"; status: string }
  | { outcome: "endpointInactive" };

export async function replayDelivery(pool: pg.Pool, tenantId: string, deliveryId: string): Promise<ReplayResult> {
  return withTransaction(pool, async (client) => {
    const target = await findReplayTarget(client, tenantId, deliveryId);
    if (!target) return { outcome: "notFound" };
    // Only dead deliveries: a succeeded one would be dropped by a receiver that deduplicates by
    // webhook-id, and a pending or retrying one is still on its way.
    if (target.status !== "dead") return { outcome: "notDead", status: target.status };
    if (!target.endpointActive) return { outcome: "endpointInactive" };

    const created = await insertReplay(client, target);
    if (created) {
      await insertOutboxMessages(client, tenantId, [created.id]);
      return { outcome: "created", replay: created, tenantId };
    }
    // Already replayed (a double click, or a request that raced this one): the same answer again.
    const existing = await findReplayOf(client, deliveryId);
    if (!existing) throw new Error(`replay of ${deliveryId} conflicted but was not found`);
    return { outcome: "existing", replay: existing, tenantId };
  });
}
