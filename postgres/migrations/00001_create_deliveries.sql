-- +goose Up
-- deliveries is the notifier's idempotent send log. The (application,
-- idempotency_key) pair is unique so a repeat send returns the first record
-- instead of delivering twice.
CREATE TABLE deliveries (
    id              uuid        PRIMARY KEY,
    application     text        NOT NULL,
    channel         text        NOT NULL,
    recipient       text        NOT NULL,
    status          text        NOT NULL,
    idempotency_key text        NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX deliveries_idempotency_unique ON deliveries (application, idempotency_key);

-- outbox holds sends to publish, so a request never blocks on a channel.
CREATE TABLE outbox (
    id           uuid        PRIMARY KEY,
    topic        text        NOT NULL,
    payload      bytea       NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);

CREATE INDEX outbox_unpublished_idx ON outbox (created_at) WHERE published_at IS NULL;

-- +goose Down
DROP TABLE outbox;
DROP TABLE deliveries;
