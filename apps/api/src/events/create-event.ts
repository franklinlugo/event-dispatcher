// Transactional outbox: the event, its deliveries and their outbox messages are written in ONE
// transaction. A crash or error at any point leaves nothing behind, so there is never an event
// without its outbox messages (lost delivery) nor an outbox message without its event.
// The API never talks to RabbitMQ; the publisher picks the outbox rows up after COMMIT.
// An optional idempotency key makes the whole operation safe to retry (see README decision 12).
import type pg from "pg";
import { withTransaction } from "@event-dispatcher/shared/db/transaction";
import { findEventByIdempotencyKey, insertDeliveries, insertEvent, insertOutboxMessages } from "./queries.ts";

export interface CreatedEvent {
  id: string;
  type: string;
  createdAt: Date;
  deliveries: number;
}

// created: a new event. replayed: the key was already used for the same request, so nothing is
// written and the original event is returned. keyReused: the key was used for a different request.
export type CreateEventResult =
  | { outcome: "created"; event: CreatedEvent }
  | { outcome: "replayed"; event: CreatedEvent }
  | { outcome: "keyReused"; existingEventId: string };

export async function createEvent(
  pool: pg.Pool,
  input: { tenantId: string; type: string; payload: Record<string, unknown>; idempotencyKey: string | null },
): Promise<CreateEventResult> {
  const { idempotencyKey } = input;
  return withTransaction(pool, async (client) => {
    const event = await insertEvent(client, input);
    if (event) {
      const deliveryIds = await insertDeliveries(client, { tenantId: input.tenantId, eventId: event.id, type: input.type });
      await insertOutboxMessages(client, input.tenantId, deliveryIds);
      return {
        outcome: "created",
        event: { id: event.id, type: input.type, createdAt: event.createdAt, deliveries: deliveryIds.length },
      };
    }

    // The INSERT only skips a row when the key is set and already taken.
    if (idempotencyKey === null) throw new Error("INSERT without an idempotency key returned no row");
    const existing = await findEventByIdempotencyKey(client, { ...input, idempotencyKey });
    if (!existing) throw new Error("idempotency key conflict but no event holds the key");
    if (!existing.sameRequest) return { outcome: "keyReused", existingEventId: existing.id };
    const { sameRequest: _sameRequest, ...replayed } = existing;
    return { outcome: "replayed", event: replayed };
  });
}
