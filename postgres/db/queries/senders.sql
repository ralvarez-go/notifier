-- name: ListSenders :many
SELECT application, from_address, from_name, reply_to, dkim_selector, updated_at, updated_by
FROM application_senders
ORDER BY application;

-- name: UpsertSender :exec
INSERT INTO application_senders (application, from_address, from_name, reply_to, dkim_selector, updated_at, updated_by)
VALUES (
    sqlc.arg(application), sqlc.arg(from_address), sqlc.arg(from_name), sqlc.arg(reply_to),
    sqlc.arg(dkim_selector), sqlc.arg(updated_at), sqlc.arg(updated_by)
)
ON CONFLICT (application) DO UPDATE SET
    from_address = EXCLUDED.from_address,
    from_name = EXCLUDED.from_name,
    reply_to = EXCLUDED.reply_to,
    dkim_selector = EXCLUDED.dkim_selector,
    updated_at = EXCLUDED.updated_at,
    updated_by = EXCLUDED.updated_by;

-- name: DeleteSender :execrows
DELETE FROM application_senders WHERE application = sqlc.arg(application);
