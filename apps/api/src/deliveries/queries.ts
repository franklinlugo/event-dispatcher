// SQL for manual replay. Every function takes the transaction's client (see replay.ts).
import type { Db } from "@event-dispatcher/shared/db/transaction";

export interface ReplayTarget {
  id: string;
  status: string;
  eventId: string;
  endpointId: string;
  endpointActive: boolean;
}

// The delivery to replay, or null when the tenant has no such delivery (another tenant's included).
export async function findReplayTarget(db: Db, tenantId: string, deliveryId: string): Promise<ReplayTarget | null> {
  const result = await db.query<{ id: string; status: string; event_id: string; endpoint_id: string; is_active: boolean }>(
    `SELECT d.id, d.status, d.event_id, d.endpoint_id, en.is_active
     FROM deliveries d
     JOIN events ev ON ev.id = d.event_id
     JOIN endpoints en ON en.id = d.endpoint_id
     WHERE d.id = $1 AND ev.tenant_id = $2`,
    [deliveryId, tenantId],
  );
  const row = result.rows[0];
  if (!row) return null;
  return { id: row.id, status: row.status, eventId: row.event_id, endpointId: row.endpoint_id, endpointActive: row.is_active };
}

export interface ReplayDelivery {
  id: string;
  eventId: string;
  endpointId: string;
  replayOf: string;
  status: string;
  attemptCount: number;
  createdAt: Date;
}

const REPLAY_COLUMNS = "id, event_id, endpoint_id, replay_of, status, attempt_count, created_at";

function toReplay(row: {
  id: string;
  event_id: string;
  endpoint_id: string;
  replay_of: string;
  status: string;
  attempt_count: number;
  created_at: Date;
}): ReplayDelivery {
  return {
    id: row.id,
    eventId: row.event_id,
    endpointId: row.endpoint_id,
    replayOf: row.replay_of,
    status: row.status,
    attemptCount: row.attempt_count,
    createdAt: row.created_at,
  };
}

// Inserts the replay of `target`, or returns null when it already has one. If another transaction
// is inserting a replay of the same delivery right now, Postgres makes this INSERT wait for it
// (unique deliveries_replay_of_key) and then skips it, so racing requests never create two.
export async function insertReplay(db: Db, target: ReplayTarget): Promise<ReplayDelivery | null> {
  const result = await db.query<Parameters<typeof toReplay>[0]>(
    `INSERT INTO deliveries (event_id, endpoint_id, replay_of) VALUES ($1, $2, $3)
     ON CONFLICT (replay_of) DO NOTHING
     RETURNING ${REPLAY_COLUMNS}`,
    [target.eventId, target.endpointId, target.id],
  );
  const row = result.rows[0];
  return row ? toReplay(row) : null;
}

export async function findReplayOf(db: Db, deliveryId: string): Promise<ReplayDelivery | null> {
  const result = await db.query<Parameters<typeof toReplay>[0]>(
    `SELECT ${REPLAY_COLUMNS} FROM deliveries WHERE replay_of = $1`,
    [deliveryId],
  );
  const row = result.rows[0];
  return row ? toReplay(row) : null;
}
