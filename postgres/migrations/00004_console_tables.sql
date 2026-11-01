-- +goose Up
-- The operator console's persistence. discarded_at marks a failed delivery the
-- operator has dismissed from the dead-letter list (the record stays); it is a
-- nullable column without a default, so adding it does not rewrite the table.
ALTER TABLE deliveries ADD COLUMN discarded_at timestamptz;

-- delivery_attempts is the per-delivery timeline: the worker writes one row per
-- attempt in the transaction that finishes or reschedules the job, and a retry
-- from the dead-letter list leaves a 'rescheduled' marker row. application and
-- channel are copied from the delivery so usage and throughput counts need no
-- join. There is deliberately no unique (delivery_id, attempt_no): a retry resets
-- the attempt counter. reason is a short classification, never a provider
-- payload, and the message body is never stored here.
CREATE TABLE delivery_attempts (
    id              uuid        PRIMARY KEY,
    delivery_id     uuid        NOT NULL REFERENCES deliveries (id) ON DELETE CASCADE,
    application     text        NOT NULL,
    channel         text        NOT NULL,
    attempt_no      integer     NOT NULL,
    started_at      timestamptz NOT NULL,
    duration_ms     integer     NOT NULL,
    outcome         text        NOT NULL CHECK (outcome IN ('sent', 'failed', 'rescheduled')),
    reason          text        NOT NULL DEFAULT '',
    next_attempt_at timestamptz
);

-- application_queue_state holds the pause switch per application. The row named
-- '*' pauses every application. A paused application's jobs are not claimed;
-- nothing is dropped.
CREATE TABLE application_queue_state (
    application text        PRIMARY KEY,
    paused      boolean     NOT NULL,
    paused_by   text        NOT NULL DEFAULT '',
    updated_at  timestamptz NOT NULL
);

-- +goose Down
DROP TABLE application_queue_state;
DROP TABLE delivery_attempts;
ALTER TABLE deliveries DROP COLUMN discarded_at;
