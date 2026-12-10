-- Delivery results waiting to be published to Kafka. The worker inserts a row in the same
-- transaction that records the attempt, so a result is stored only if its message is stored too.
-- The publisher's result relay publishes pending rows and sets published_at.
-- Separate from outbox (RabbitMQ), so an outage of one broker never blocks the other's rows.
CREATE TABLE result_outbox (
  id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  topic         text NOT NULL,
  message_key   text NOT NULL,
  payload       jsonb NOT NULL,
  created_at    timestamptz NOT NULL DEFAULT now(),
  published_at  timestamptz
);

-- The relay looks for pending rows, never "rows after the last id": identity ids are assigned at
-- insert but become visible at commit, so a cursor over ids skips rows that commit late.
CREATE INDEX result_outbox_pending_idx ON result_outbox (id) WHERE published_at IS NULL;
