// Message contract between the API (writes the outbox), the publisher, and the worker.
// Messages are thin: they carry only ids. The worker loads everything else from Postgres,
// so secrets never travel through the broker and a retried message never uses stale data.

export const DELIVERY_REQUESTED = "delivery.requested";

export interface DeliveryRequestedMessage {
  deliveryId: string;
}

