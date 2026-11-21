-- +goose Up
-- An application used to exist only as a key in the apps file. These tables make registering one
-- an act in the database (docs/designs/2026-11-15-applications-registered-in-the-console.md):
-- applications is the registration, application_push the web-push identity, application_limits the
-- rate caps. The email sender stays in application_senders, which this migration leaves as it is.
-- The apps file becomes a seed: a boot inserts what is missing and never overwrites a row.
-- Nothing secret lives here: vapid_private_key_file is a path to a mounted file. code is immutable
-- (it is the token audience).
CREATE TABLE applications (
    code        text        PRIMARY KEY,
    created_at  timestamptz NOT NULL,
    created_by  text        NOT NULL DEFAULT '',
    archived_at timestamptz
);

CREATE TABLE application_push (
    application            text        PRIMARY KEY REFERENCES applications (code),
    subscriber             text        NOT NULL,
    vapid_public_key       text        NOT NULL,
    vapid_private_key_file text        NOT NULL DEFAULT '',
    allowed_hosts          text[]      NOT NULL DEFAULT '{}',
    updated_at             timestamptz NOT NULL,
    updated_by             text        NOT NULL DEFAULT ''
);

CREATE TABLE application_limits (
    application      text        PRIMARY KEY REFERENCES applications (code),
    email_per_minute integer     NOT NULL DEFAULT 0 CHECK (email_per_minute >= 0),
    push_per_minute  integer     NOT NULL DEFAULT 0 CHECK (push_per_minute >= 0),
    email_per_day    integer     NOT NULL DEFAULT 0 CHECK (email_per_day >= 0),
    updated_at       timestamptz NOT NULL,
    updated_by       text        NOT NULL DEFAULT ''
);

-- A sender saved in the console belongs to a registered application.
INSERT INTO applications (code, created_at, created_by)
SELECT application, now(), 'migration 00011' FROM application_senders
ON CONFLICT (code) DO NOTHING;

-- +goose Down
DROP TABLE application_limits;
DROP TABLE application_push;
DROP TABLE applications;
