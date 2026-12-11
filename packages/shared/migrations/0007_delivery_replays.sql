-- Manual replay of dead deliveries. A replay is a new delivery row pointing at the one it
-- replays: it gets its own attempts (attempt numbers and result ids start fresh, so neither the
-- attempt history nor the metrics deduplication collide) and the history shows both.
ALTER TABLE deliveries ADD COLUMN replay_of uuid REFERENCES deliveries (id);

-- The fan-out guard (one delivery per event and endpoint) now covers original deliveries only;
-- replays repeat the pair on purpose.
ALTER TABLE deliveries DROP CONSTRAINT deliveries_event_id_endpoint_id_key;
CREATE UNIQUE INDEX deliveries_event_id_endpoint_id_original_idx
  ON deliveries (event_id, endpoint_id) WHERE replay_of IS NULL;

-- At most one replay per delivery, even when replay requests race: the second insert waits for
-- the first transaction and then conflicts. A dead replay can be replayed in turn.
ALTER TABLE deliveries ADD CONSTRAINT deliveries_replay_of_key UNIQUE (replay_of);

-- The history reads every delivery of an event; the partial index above cannot serve that query.
CREATE INDEX deliveries_event_id_idx ON deliveries (event_id);
