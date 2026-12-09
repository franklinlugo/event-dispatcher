-- 0003_endpoint_circuit_breaker.sql
-- Circuit breaker state per endpoint, shared by every worker. The circuit is closed while
-- circuit_open_until is NULL; open until that time; and half-open once it has passed, when one
-- worker may claim a single trial request.
ALTER TABLE endpoints
  ADD COLUMN consecutive_failures integer NOT NULL DEFAULT 0 CHECK (consecutive_failures >= 0),
  ADD COLUMN circuit_open_until timestamptz;
