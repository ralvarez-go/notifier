-- +goose NO TRANSACTION
-- +goose Up
-- Indexes for the operator console. CONCURRENTLY keeps writes flowing while they
-- build, which is why this migration cannot run inside a transaction.

-- The attempt timeline of one delivery.
CREATE INDEX CONCURRENTLY IF NOT EXISTS delivery_attempts_delivery_idx
    ON delivery_attempts (delivery_id, id);

-- Rate-limit usage ("sent by this application on this channel since ...").
CREATE INDEX CONCURRENTLY IF NOT EXISTS delivery_attempts_usage_idx
    ON delivery_attempts (application, channel, started_at) WHERE outcome = 'sent';

-- Throughput across applications over a recent window.
CREATE INDEX CONCURRENTLY IF NOT EXISTS delivery_attempts_sent_idx
    ON delivery_attempts (started_at) WHERE outcome = 'sent';

-- The dead-letter list and its per-reason counts: failed and not discarded.
CREATE INDEX CONCURRENTLY IF NOT EXISTS deliveries_dead_letter_idx
    ON deliveries (id DESC) INCLUDE (application, channel, failure_reason)
    WHERE status = 'failed' AND discarded_at IS NULL;

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS deliveries_dead_letter_idx;
DROP INDEX CONCURRENTLY IF EXISTS delivery_attempts_sent_idx;
DROP INDEX CONCURRENTLY IF EXISTS delivery_attempts_usage_idx;
DROP INDEX CONCURRENTLY IF EXISTS delivery_attempts_delivery_idx;
