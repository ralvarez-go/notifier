-- +goose NO TRANSACTION
-- +goose Up
-- The dispatcher hands claimed jobs to consumers (a broker, or the in-process
-- pool). lease_token is the claim's capability: a claim stamps a fresh token, and
-- Acquire swaps it for a send lease only while it still matches, so a duplicate,
-- stale or replayed message can never start a second send. NULL means the job is
-- not claimed for a handover. Adding a nullable column is metadata-only; the
-- index is built CONCURRENTLY, which is why this migration has no transaction.
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS lease_token uuid;

-- Per-channel claims ("due email jobs", "due push jobs") so one slow channel
-- cannot starve the other.
CREATE INDEX CONCURRENTLY IF NOT EXISTS outbox_topic_due_idx
    ON outbox (topic, next_attempt_at, id) WHERE published_at IS NULL;

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS outbox_topic_due_idx;
ALTER TABLE outbox DROP COLUMN IF EXISTS lease_token;
