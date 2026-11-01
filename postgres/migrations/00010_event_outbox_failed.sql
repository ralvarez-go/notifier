-- +goose NO TRANSACTION
-- +goose Up
-- A parked event can never be published: the sink rejected it at encode or
-- validation time, which no retry fixes. failed_at marks it so the relay stops
-- claiming it and the backlog count excludes it, while failure_reason says why.
-- An operator can see it and retry it after a fix. It still counts as
-- unpublished for its delivery's ordering, so the delivery's later events wait
-- for the retry instead of overtaking it.
-- Adding a nullable column and a defaulted one is metadata-only; the index is
-- built CONCURRENTLY, which is why this migration has no transaction.
ALTER TABLE event_outbox ADD COLUMN IF NOT EXISTS failed_at timestamptz;
ALTER TABLE event_outbox ADD COLUMN IF NOT EXISTS failure_reason text NOT NULL DEFAULT '';

CREATE INDEX CONCURRENTLY IF NOT EXISTS event_outbox_failed_idx
    ON event_outbox (failed_at) WHERE failed_at IS NOT NULL;

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS event_outbox_failed_idx;
ALTER TABLE event_outbox DROP COLUMN IF EXISTS failure_reason;
ALTER TABLE event_outbox DROP COLUMN IF EXISTS failed_at;
