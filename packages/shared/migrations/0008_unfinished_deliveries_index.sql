-- The publisher's stale delivery sweep looks for unfinished deliveries that have not changed for
-- a while. Almost every delivery ends succeeded or dead, so a partial index keeps only the few
-- unfinished ones and the sweep does not scan the whole table every few seconds.
CREATE INDEX deliveries_unfinished_updated_at_idx ON deliveries (updated_at)
  WHERE status IN ('pending', 'retrying');
