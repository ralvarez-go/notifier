-- +goose NO TRANSACTION
-- +goose Up
-- The operator console's windowed counts and the retention prune both range over
-- created_at. CONCURRENTLY keeps writes flowing while the index builds, which is
-- why this migration cannot run inside a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS deliveries_created_idx
    ON deliveries (created_at) INCLUDE (status, channel);

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS deliveries_created_idx;
