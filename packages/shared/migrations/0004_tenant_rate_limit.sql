-- 0004_tenant_rate_limit.sql
-- Token bucket per tenant for POST /events. Both columns NULL means a full bucket (a tenant that
-- never published); the bucket size and refill rate live in the API code.
ALTER TABLE tenants
  ADD COLUMN rate_limit_tokens double precision,
  ADD COLUMN rate_limit_refilled_at timestamptz;
