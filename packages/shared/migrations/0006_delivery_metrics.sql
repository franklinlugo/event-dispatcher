-- Delivery metrics built by the metrics consumer from the Kafka topic delivery.results.
-- No foreign keys: the stream is self-contained, and these rows are derived data that can be
-- rebuilt by replaying the topic with a new consumer group.

-- Every result already counted, so a duplicate message (relay re-send or Kafka redelivery) is
-- counted once. Rows older than the topic's retention can be pruned: they can never come back.
CREATE TABLE metrics_processed_results (
  result_id     text PRIMARY KEY,
  processed_at  timestamptz NOT NULL DEFAULT now()
);

-- One row per endpoint and hour (UTC). Average latency = total_duration_ms / attempts.
CREATE TABLE endpoint_metrics_hourly (
  tenant_id          uuid NOT NULL,
  endpoint_id        uuid NOT NULL,
  hour               timestamptz NOT NULL,
  attempts           integer NOT NULL CHECK (attempts >= 0),
  succeeded          integer NOT NULL CHECK (succeeded >= 0),
  failed             integer NOT NULL CHECK (failed >= 0),
  deliveries_dead    integer NOT NULL CHECK (deliveries_dead >= 0),
  total_duration_ms  bigint NOT NULL CHECK (total_duration_ms >= 0),
  PRIMARY KEY (tenant_id, endpoint_id, hour)
);
