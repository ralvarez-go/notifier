-- +goose NO TRANSACTION
-- +goose Up
-- event_outbox holds delivery outcome events until a relay has published them. A
-- row is written in the same transaction as the state change it describes, so an
-- event exists if and only if the change committed. It carries ids and short
-- codes only: never the message body or the recipient.
CREATE TABLE IF NOT EXISTS event_outbox (
    event_id        uuid        PRIMARY KEY,
    kind            text        NOT NULL,
    aggregate_id    uuid        NOT NULL,
    application     text        NOT NULL,
    channel         text        NOT NULL,
    idempotency_key text        NOT NULL DEFAULT '',
    attempts        integer     NOT NULL DEFAULT 0,
    reason          text        NOT NULL DEFAULT '',
    operator_id     text        NOT NULL DEFAULT '',
    occurred_at     timestamptz NOT NULL,
    published_at    timestamptz,
    publish_tries   integer     NOT NULL DEFAULT 0,
    next_attempt_at timestamptz NOT NULL DEFAULT now()
);

-- The relay's scan: unpublished rows in event order.
CREATE INDEX CONCURRENTLY IF NOT EXISTS event_outbox_unpublished_idx
    ON event_outbox (occurred_at, event_id) WHERE published_at IS NULL;

-- Per-delivery ordering: is an earlier event of this delivery still unpublished?
CREATE INDEX CONCURRENTLY IF NOT EXISTS event_outbox_aggregate_idx
    ON event_outbox (aggregate_id, occurred_at, event_id) WHERE published_at IS NULL;

-- The purge of published rows.
CREATE INDEX CONCURRENTLY IF NOT EXISTS event_outbox_published_idx
    ON event_outbox (published_at) WHERE published_at IS NOT NULL;

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS event_outbox_published_idx;
DROP INDEX CONCURRENTLY IF EXISTS event_outbox_aggregate_idx;
DROP INDEX CONCURRENTLY IF EXISTS event_outbox_unpublished_idx;
DROP TABLE IF EXISTS event_outbox;
