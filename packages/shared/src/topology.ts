// Declares the exchange, queue and binding the deliveries flow needs (publisher and worker both
// call it, so either can start first). Declarations are idempotent, so this runs on every
// startup.
//
// Why before publishing: RabbitMQ silently drops a message whose routing key matches no queue,
// and still confirms it. Publishing before the binding exists would mark outbox rows as
// published while the messages vanish.
import type amqp from "amqplib";
import { DELIVERIES_EXCHANGE, DELIVERIES_QUEUE, DELIVERY_REQUESTED } from "./messages.ts";

export interface Topology {
  exchange: string;
  queue: string;
}

export const DELIVERIES_TOPOLOGY: Topology = { exchange: DELIVERIES_EXCHANGE, queue: DELIVERIES_QUEUE };

export async function assertTopology(channel: amqp.Channel, topology: Topology): Promise<void> {
  // durable: the exchange and queue survive a broker restart.
  await channel.assertExchange(topology.exchange, "direct", { durable: true });
  await channel.assertQueue(topology.queue, { durable: true });
  await channel.bindQueue(topology.queue, topology.exchange, DELIVERY_REQUESTED);
}
