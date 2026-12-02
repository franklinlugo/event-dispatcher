// Transactional outbox: the event, its deliveries and their outbox messages are written in ONE
// transaction. A crash or error at any point leaves nothing behind, so there is never an event
// without its outbox messages (lost delivery) nor an outbox message without its event.
// The API never talks to RabbitMQ; the publisher picks the outbox rows up after COMMIT.
import type pg from "pg";
import { withTransaction } from "@event-dispatcher/shared/db/transaction";
import { insertDeliveries, insertEvent, insertOutboxMessages } from "./queries.ts";

export interface CreatedEvent {
  id: string;
  type: string;
  createdAt: Date;
  deliveries: number;
}

export async function createEvent(
  pool: pg.Pool,
  input: { tenantId: string; type: string; payload: Record<string, unknown> },
): Promise<CreatedEvent> {
  return withTransaction(pool, async (client) => {
    const event = await insertEvent(client, input);
    const deliveryIds = await insertDeliveries(client, { tenantId: input.tenantId, eventId: event.id, type: input.type });
    await insertOutboxMessages(client, deliveryIds);
    return { id: event.id, type: input.type, createdAt: event.createdAt, deliveries: deliveryIds.length };
  });
}
