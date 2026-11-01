-- name: AdminListDeliveries :many
-- Newest-first keyset page across applications for the operator console. Pass a
-- null application for all of them and a null cursor for the first page.
-- dead_letter keeps only failed deliveries not yet discarded; search is an
-- already LIKE-escaped substring of the recipient, key or id. states is any of
-- queued, retrying, sent, failed, dead_lettered, discarded (empty: every state).
-- Each row carries the job's attempts (finished ones too) and, while it is queued,
-- its next attempt time (the epoch when it is not pending).
SELECT d.id, d.application, d.channel, d.recipient, d.status, d.idempotency_key,
       d.created_at, d.failure_reason, d.discarded_at,
       COALESCE(o.attempts, 0)::int AS attempts,
       COALESCE(CASE WHEN d.status = 'queued' THEN o.next_attempt_at END, 'epoch'::timestamptz)::timestamptz AS next_attempt_at
FROM deliveries d
LEFT JOIN outbox o ON o.id = d.id
WHERE (sqlc.narg('application')::text IS NULL OR d.application = sqlc.narg('application')::text)
  AND (sqlc.narg('before')::uuid IS NULL OR d.id < sqlc.narg('before')::uuid)
  AND (sqlc.narg('status')::text IS NULL OR d.status = sqlc.narg('status')::text)
  AND (sqlc.narg('channel')::text IS NULL OR d.channel = sqlc.narg('channel')::text)
  AND (sqlc.narg('failure_reason')::text IS NULL OR d.failure_reason = sqlc.narg('failure_reason')::text)
  AND (NOT sqlc.arg(dead_letter)::boolean OR (d.status = 'failed' AND d.discarded_at IS NULL))
  AND (sqlc.narg('from_time')::timestamptz IS NULL OR d.created_at >= sqlc.narg('from_time')::timestamptz)
  AND (sqlc.narg('to_time')::timestamptz IS NULL OR d.created_at < sqlc.narg('to_time')::timestamptz)
  AND (cardinality(sqlc.arg(states)::text[]) = 0 OR (
        ('queued' = ANY(sqlc.arg(states)::text[]) AND d.status = 'queued' AND o.attempts IS NOT DISTINCT FROM 0)
     OR ('queued' = ANY(sqlc.arg(states)::text[]) AND d.status = 'queued' AND o.id IS NULL)
     OR ('retrying' = ANY(sqlc.arg(states)::text[]) AND d.status = 'queued' AND o.attempts > 0)
     OR ('sent' = ANY(sqlc.arg(states)::text[]) AND d.status = 'sent')
     OR ('failed' = ANY(sqlc.arg(states)::text[]) AND d.status = 'failed')
     OR ('dead_lettered' = ANY(sqlc.arg(states)::text[]) AND d.status = 'failed' AND d.discarded_at IS NULL)
     OR ('discarded' = ANY(sqlc.arg(states)::text[]) AND d.status = 'failed' AND d.discarded_at IS NOT NULL)))
  AND (sqlc.narg('search')::text IS NULL
       OR d.recipient ILIKE '%' || sqlc.narg('search')::text || '%'
       OR d.idempotency_key ILIKE '%' || sqlc.narg('search')::text || '%'
       OR d.id::text ILIKE '%' || sqlc.narg('search')::text || '%')
ORDER BY d.id DESC
LIMIT sqlc.arg(page_limit);

-- name: AdminCountDeliveries :one
-- How many deliveries the same filter matches, up to count_cap (so a huge table
-- stays cheap; a result equal to the cap reads as "at least").
SELECT count(*)::bigint AS n
FROM (
    SELECT 1
    FROM deliveries d
    LEFT JOIN outbox o ON o.id = d.id
    WHERE (sqlc.narg('application')::text IS NULL OR d.application = sqlc.narg('application')::text)
      AND (sqlc.narg('status')::text IS NULL OR d.status = sqlc.narg('status')::text)
      AND (sqlc.narg('channel')::text IS NULL OR d.channel = sqlc.narg('channel')::text)
      AND (sqlc.narg('failure_reason')::text IS NULL OR d.failure_reason = sqlc.narg('failure_reason')::text)
      AND (NOT sqlc.arg(dead_letter)::boolean OR (d.status = 'failed' AND d.discarded_at IS NULL))
      AND (sqlc.narg('from_time')::timestamptz IS NULL OR d.created_at >= sqlc.narg('from_time')::timestamptz)
      AND (sqlc.narg('to_time')::timestamptz IS NULL OR d.created_at < sqlc.narg('to_time')::timestamptz)
      AND (cardinality(sqlc.arg(states)::text[]) = 0 OR (
            ('queued' = ANY(sqlc.arg(states)::text[]) AND d.status = 'queued' AND o.attempts IS NOT DISTINCT FROM 0)
         OR ('queued' = ANY(sqlc.arg(states)::text[]) AND d.status = 'queued' AND o.id IS NULL)
         OR ('retrying' = ANY(sqlc.arg(states)::text[]) AND d.status = 'queued' AND o.attempts > 0)
         OR ('sent' = ANY(sqlc.arg(states)::text[]) AND d.status = 'sent')
         OR ('failed' = ANY(sqlc.arg(states)::text[]) AND d.status = 'failed')
         OR ('dead_lettered' = ANY(sqlc.arg(states)::text[]) AND d.status = 'failed' AND d.discarded_at IS NULL)
         OR ('discarded' = ANY(sqlc.arg(states)::text[]) AND d.status = 'failed' AND d.discarded_at IS NOT NULL)))
      AND (sqlc.narg('search')::text IS NULL
           OR d.recipient ILIKE '%' || sqlc.narg('search')::text || '%'
           OR d.idempotency_key ILIKE '%' || sqlc.narg('search')::text || '%'
           OR d.id::text ILIKE '%' || sqlc.narg('search')::text || '%')
    LIMIT sqlc.arg(count_cap)
) matched;

-- name: AdminCountByStatus :many
SELECT status, count(*)::bigint AS n
FROM deliveries
WHERE created_at >= sqlc.arg(since)
GROUP BY status;

-- name: AdminCountByChannel :many
SELECT channel, count(*)::bigint AS n
FROM deliveries
WHERE created_at >= sqlc.arg(since)
GROUP BY channel;

-- name: AdminFailureReasons :many
SELECT failure_reason, count(*)::bigint AS n
FROM deliveries
WHERE status = 'failed' AND created_at >= sqlc.arg(since)
GROUP BY failure_reason;

-- name: AdminDaily :many
SELECT to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD') AS day, status, count(*)::bigint AS n
FROM deliveries
WHERE created_at >= sqlc.arg(since)
GROUP BY 1, 2
ORDER BY 1;

-- name: AdminQueue :one
-- Pending jobs, the ones already retried, and the age of the oldest (the epoch
-- when the queue is empty).
SELECT count(*)::bigint AS pending,
       (count(*) FILTER (WHERE attempts > 0))::bigint AS retrying,
       COALESCE(min(created_at), 'epoch'::timestamptz)::timestamptz AS oldest
FROM outbox
WHERE published_at IS NULL;

-- name: AdminApplications :many
SELECT DISTINCT application
FROM deliveries
ORDER BY application;

-- name: PruneSelectDeliveries :many
-- The oldest finished deliveries before the cutoff. A delivery still queued is
-- never pruned, and SKIP LOCKED lets replicas prune without waiting on each other.
SELECT id
FROM deliveries
WHERE created_at < sqlc.arg(before)
  AND status <> 'queued'
ORDER BY created_at, id
LIMIT sqlc.arg(batch)
FOR UPDATE SKIP LOCKED;

-- name: PruneDeleteOutbox :exec
DELETE FROM outbox WHERE id = ANY(sqlc.arg(ids)::uuid[]);

-- name: PruneDeleteDeliveries :execrows
DELETE FROM deliveries WHERE id = ANY(sqlc.arg(ids)::uuid[]);
