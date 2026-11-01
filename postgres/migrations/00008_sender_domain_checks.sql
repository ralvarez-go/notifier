-- +goose Up
-- The last sender-domain check (SPF, DKIM, DMARC) of each application's email domain, scheduled
-- or on demand. One row per application and check kind, replaced by the next check, so every
-- replica and every restart sees the same answer. It holds DNS verdicts and records only.
CREATE TABLE sender_domain_checks (
    application text        NOT NULL,
    kind        text        NOT NULL,
    domain      text        NOT NULL,
    name        text        NOT NULL,
    result      text        NOT NULL CHECK (result IN ('pass', 'warn', 'fail')),
    record      text        NOT NULL DEFAULT '',
    detail      text        NOT NULL DEFAULT '',
    checked_at  timestamptz NOT NULL,
    PRIMARY KEY (application, kind)
);

-- +goose Down
DROP TABLE sender_domain_checks;
