-- name: GetDelivery :one
SELECT *
FROM deliveries
WHERE id = sqlc.arg(id) AND application = sqlc.arg(application);

-- name: FindDeliveryByKey :one
SELECT *
FROM deliveries
WHERE application = sqlc.arg(application) AND idempotency_key = sqlc.arg(idempotency_key);

-- name: ListDeliveries :many
-- Keyset page of one application's deliveries ordered by id; pass a null
-- cursor for the first page.
SELECT *
FROM deliveries
WHERE application = sqlc.arg(application)
  AND (sqlc.narg('after')::uuid IS NULL OR id > sqlc.narg('after')::uuid)
  AND (sqlc.narg('status')::text IS NULL OR status = sqlc.narg('status')::text)
  AND (sqlc.narg('channel')::text IS NULL OR channel = sqlc.narg('channel')::text)
  AND (sqlc.narg('failure_reason')::text IS NULL OR failure_reason = sqlc.narg('failure_reason')::text)
ORDER BY id
LIMIT sqlc.arg(page_limit);

-- name: InsertDelivery :one
INSERT INTO deliveries (id, application, channel, recipient, status, idempotency_key)
VALUES (sqlc.arg(id), sqlc.arg(application), sqlc.arg(channel), sqlc.arg(recipient),
        sqlc.arg(status), sqlc.arg(idempotency_key))
RETURNING *;

-- name: SettleDelivery :execrows
UPDATE deliveries
   SET status = sqlc.arg(status), failure_reason = sqlc.arg(failure_reason)
 WHERE id = sqlc.arg(id);
