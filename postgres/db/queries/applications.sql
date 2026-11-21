-- name: ListApplications :many
SELECT code, created_at, created_by, archived_at
FROM applications
ORDER BY code;

-- name: ListApplicationPush :many
SELECT application, subscriber, vapid_public_key, vapid_private_key_file, allowed_hosts, updated_at, updated_by
FROM application_push
ORDER BY application;

-- name: ListApplicationLimits :many
SELECT application, email_per_minute, push_per_minute, email_per_day, updated_at, updated_by
FROM application_limits
ORDER BY application;

-- The seed inserts: each is idempotent and never overwrites, so a boot after a console edit leaves
-- the edit alone and a boot interrupted halfway is finished by the next one.

-- name: SeedApplication :execrows
INSERT INTO applications (code, created_at, created_by)
VALUES (sqlc.arg(code), sqlc.arg(created_at), sqlc.arg(created_by))
ON CONFLICT (code) DO NOTHING;

-- name: SeedApplicationPush :execrows
INSERT INTO application_push (
    application, subscriber, vapid_public_key, vapid_private_key_file, allowed_hosts, updated_at, updated_by
)
VALUES (
    sqlc.arg(application), sqlc.arg(subscriber), sqlc.arg(vapid_public_key), sqlc.arg(vapid_private_key_file),
    sqlc.arg(allowed_hosts), sqlc.arg(updated_at), sqlc.arg(updated_by)
)
ON CONFLICT (application) DO NOTHING;

-- name: SeedApplicationLimits :execrows
INSERT INTO application_limits (
    application, email_per_minute, push_per_minute, email_per_day, updated_at, updated_by
)
VALUES (
    sqlc.arg(application), sqlc.arg(email_per_minute), sqlc.arg(push_per_minute), sqlc.arg(email_per_day),
    sqlc.arg(updated_at), sqlc.arg(updated_by)
)
ON CONFLICT (application) DO NOTHING;
