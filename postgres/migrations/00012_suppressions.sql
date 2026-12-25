-- +goose Up
-- Email suppressions block sends to addresses reported as permanently bounced
-- or marked as spam by the email provider. The original delivery record is
-- never deleted; removed_at soft-unsuppresses so the audit trail stays intact.
CREATE TABLE IF NOT EXISTS email_suppressions (
    id                uuid        PRIMARY KEY,
    application       text        NOT NULL,
    address           text        NOT NULL,
    reason            text        NOT NULL,
    source            text        NOT NULL,
    provider_event_id text        NOT NULL DEFAULT '',
    delivery_id       uuid,
    created_at        timestamptz NOT NULL,
    removed_at        timestamptz
);

CREATE UNIQUE INDEX IF NOT EXISTS email_suppressions_active_idx
    ON email_suppressions (application, address) WHERE removed_at IS NULL;

-- Replay deduplication for signed provider webhooks (one row per provider event id).
CREATE TABLE IF NOT EXISTS provider_webhook_events (
    provider    text        NOT NULL,
    event_id    text        NOT NULL,
    received_at timestamptz NOT NULL,
    PRIMARY KEY (provider, event_id)
);

-- +goose Down
DROP TABLE IF EXISTS provider_webhook_events;
DROP INDEX IF EXISTS email_suppressions_active_idx;
DROP TABLE IF EXISTS email_suppressions;
