-- +goose Up
-- The outbox becomes the delivery queue. A job and its delivery share one id
-- (the job is the delivery's pending send), so the foreign key keeps them
-- together; attempts and next_attempt_at drive retry with backoff, and a
-- claimed job's next_attempt_at is pushed out as its lease.
ALTER TABLE deliveries ADD COLUMN failure_reason text NOT NULL DEFAULT '';

ALTER TABLE outbox ADD COLUMN attempts        integer     NOT NULL DEFAULT 0;
ALTER TABLE outbox ADD COLUMN next_attempt_at timestamptz NOT NULL DEFAULT now();
ALTER TABLE outbox ADD CONSTRAINT outbox_delivery_fk FOREIGN KEY (id) REFERENCES deliveries (id);

DROP INDEX outbox_unpublished_idx;
CREATE INDEX outbox_due_idx ON outbox (next_attempt_at, id) WHERE published_at IS NULL;

-- +goose Down
DROP INDEX outbox_due_idx;
CREATE INDEX outbox_unpublished_idx ON outbox (created_at) WHERE published_at IS NULL;

ALTER TABLE outbox DROP CONSTRAINT outbox_delivery_fk;
ALTER TABLE outbox DROP COLUMN next_attempt_at;
ALTER TABLE outbox DROP COLUMN attempts;
ALTER TABLE deliveries DROP COLUMN failure_reason;
