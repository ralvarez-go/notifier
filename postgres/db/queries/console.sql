-- name: GetDeliveryByID :one
-- A delivery by id across applications, for the operator console.
SELECT *
FROM deliveries
WHERE id = sqlc.arg(id);

-- name: GetJobState :one
-- What the console may show of a delivery's job: the attempts used, when it is
-- next due, whether it is finished and the stored payload size. The payload
-- itself is never selected.
SELECT attempts, next_attempt_at, (published_at IS NOT NULL)::boolean AS finished,
       octet_length(payload)::bigint AS payload_bytes
FROM outbox
WHERE id = sqlc.arg(id);

-- name: ListAttempts :many
SELECT *
FROM delivery_attempts
WHERE delivery_id = sqlc.arg(delivery_id)
ORDER BY id;

-- name: InsertAttempt :exec
-- One timeline row; application and channel are copied from the delivery.
INSERT INTO delivery_attempts (id, delivery_id, application, channel, attempt_no,
                               started_at, duration_ms, outcome, reason, next_attempt_at)
SELECT sqlc.arg(id), d.id, d.application, d.channel, sqlc.arg(attempt_no),
       sqlc.arg(started_at), sqlc.arg(duration_ms), sqlc.arg(outcome), sqlc.arg(reason),
       sqlc.narg('next_attempt_at')::timestamptz
FROM deliveries d
WHERE d.id = sqlc.arg(delivery_id);

-- name: DeadLetterReasons :many
-- Per-reason counts of the dead-letter list under the same filters.
SELECT failure_reason, count(*)::bigint AS n
FROM deliveries
WHERE status = 'failed' AND discarded_at IS NULL
  AND (sqlc.narg('application')::text IS NULL OR application = sqlc.narg('application')::text)
  AND (sqlc.narg('channel')::text IS NULL OR channel = sqlc.narg('channel')::text)
  AND (sqlc.narg('search')::text IS NULL
       OR recipient ILIKE '%' || sqlc.narg('search')::text || '%'
       OR idempotency_key ILIKE '%' || sqlc.narg('search')::text || '%'
       OR id::text ILIKE '%' || sqlc.narg('search')::text || '%')
GROUP BY failure_reason
ORDER BY n DESC, failure_reason;

-- name: RetryDeadLetters :many
-- Back to queued, reason cleared. Only a failed, not discarded delivery moves, so
-- a repeat or a stale id is a no-op.
UPDATE deliveries
   SET status = 'queued', failure_reason = ''
 WHERE id = ANY(sqlc.arg(ids)::uuid[])
   AND status = 'failed' AND discarded_at IS NULL
RETURNING id, application, channel, idempotency_key;

-- name: ResetOutbox :execrows
-- Make a retried delivery's job pending and due again with its attempts reset.
UPDATE outbox
   SET published_at = NULL, attempts = 0, next_attempt_at = sqlc.arg(due)
 WHERE id = ANY(sqlc.arg(ids)::uuid[]);

-- name: DiscardDeadLetters :many
UPDATE deliveries
   SET discarded_at = sqlc.arg(discarded_at)
 WHERE id = ANY(sqlc.arg(ids)::uuid[])
   AND status = 'failed' AND discarded_at IS NULL
RETURNING id;

-- name: QueueByApplication :many
-- Pending jobs per application: not yet attempted, retrying, and the oldest.
SELECT d.application,
       (count(*) FILTER (WHERE o.attempts = 0))::bigint AS waiting,
       (count(*) FILTER (WHERE o.attempts > 0))::bigint AS retrying,
       COALESCE(min(d.created_at), 'epoch'::timestamptz)::timestamptz AS oldest
FROM outbox o
JOIN deliveries d ON d.id = o.id
WHERE o.published_at IS NULL
GROUP BY d.application;

-- name: SentByApplication :many
-- Sends the channels accepted per application since the start of the current window,
-- and in the window before it ([previous_since, since)), for the throughput delta.
SELECT application,
       (count(*) FILTER (WHERE started_at >= sqlc.arg(since)))::bigint AS n,
       (count(*) FILTER (WHERE started_at < sqlc.arg(since)))::bigint AS previous
FROM delivery_attempts
WHERE outcome = 'sent' AND started_at >= sqlc.arg(previous_since)
GROUP BY application;

-- name: ListQueueStates :many
SELECT *
FROM application_queue_state;

-- name: UpsertQueueState :exec
INSERT INTO application_queue_state (application, paused, paused_by, updated_at)
VALUES (sqlc.arg(application), sqlc.arg(paused), sqlc.arg(paused_by), sqlc.arg(updated_at))
ON CONFLICT (application) DO UPDATE
   SET paused = EXCLUDED.paused, paused_by = EXCLUDED.paused_by, updated_at = EXCLUDED.updated_at;

-- name: ResumeAllQueueStates :exec
UPDATE application_queue_state
   SET paused = false, paused_by = sqlc.arg(paused_by), updated_at = sqlc.arg(updated_at)
 WHERE paused;

-- name: CountSentSince :one
-- How many sends the channel accepted for the application since a point in time.
SELECT count(*)::bigint AS n
FROM delivery_attempts
WHERE application = sqlc.arg(application) AND channel = sqlc.arg(channel)
  AND outcome = 'sent' AND started_at >= sqlc.arg(since);

-- name: FailureReasonsBetween :many
-- Failed deliveries by reason, counted when they failed: the time of the last failed
-- attempt, or the creation time when no attempt was recorded. [from, to); a null
-- application is all. The failure time is computed once per failed delivery (OFFSET 0
-- keeps the planner from repeating the subquery in each comparison) and the failed
-- rows come from deliveries_failed_idx. The window cannot bound created_at from
-- below: an operator retry fails an old delivery again.
SELECT f.failure_reason, count(*)::bigint AS n
FROM (
    SELECT d.failure_reason,
           COALESCE((SELECT max(a.started_at) FROM delivery_attempts a WHERE a.delivery_id = d.id AND a.outcome = 'failed'), d.created_at) AS failed_at
    FROM deliveries d
    WHERE d.status = 'failed'
      AND (sqlc.narg('application')::text IS NULL OR d.application = sqlc.narg('application')::text)
    OFFSET 0
) f
WHERE f.failed_at >= sqlc.arg(window_from)::timestamptz AND f.failed_at < sqlc.arg(window_to)::timestamptz
GROUP BY f.failure_reason;

-- name: OutcomeSentDaily :many
-- Sends accepted in [from, to), per UTC day of the send and per application.
SELECT to_char(a.started_at AT TIME ZONE 'UTC', 'YYYY-MM-DD') AS day, d.application, count(*)::bigint AS n
FROM delivery_attempts a
JOIN deliveries d ON d.id = a.delivery_id
WHERE a.outcome = 'sent' AND a.started_at >= sqlc.arg(window_from) AND a.started_at < sqlc.arg(window_to)
GROUP BY 1, 2;

-- name: OutcomeFailedDaily :many
-- Deliveries that failed in [from, to), per UTC day of the failure, by reason and per application.
-- See FailureReasonsBetween for how the failure time is found.
SELECT to_char(f.failed_at AT TIME ZONE 'UTC', 'YYYY-MM-DD') AS day, f.application, f.failure_reason, count(*)::bigint AS n
FROM (
    SELECT d.application, d.failure_reason,
           COALESCE((SELECT max(a.started_at) FROM delivery_attempts a WHERE a.delivery_id = d.id AND a.outcome = 'failed'), d.created_at) AS failed_at
    FROM deliveries d
    WHERE d.status = 'failed'
    OFFSET 0
) f
WHERE f.failed_at >= sqlc.arg(window_from)::timestamptz AND f.failed_at < sqlc.arg(window_to)::timestamptz
GROUP BY 1, 2, 3;

-- name: BulkStates :many
-- Where each of the requested deliveries stands, to say why a bulk action skipped it.
SELECT d.id, d.status, (d.discarded_at IS NOT NULL)::boolean AS discarded,
       EXISTS (SELECT 1 FROM delivery_attempts a WHERE a.delivery_id = d.id AND a.reason = 'operator_retry')::boolean AS retried
FROM deliveries d
WHERE d.id = ANY(sqlc.arg(ids)::uuid[]);

-- name: ApplicationStatusCounts :many
SELECT status, count(*)::bigint AS n
FROM deliveries
WHERE application = sqlc.arg(application) AND created_at >= sqlc.arg(since)
GROUP BY status;

-- name: ApplicationFailureReasons :many
SELECT failure_reason, count(*)::bigint AS n
FROM deliveries
WHERE application = sqlc.arg(application) AND status = 'failed' AND created_at >= sqlc.arg(since)
GROUP BY failure_reason;

-- name: OldestPendingJob :one
-- The pending job that has waited longest, with its delivery and the reason its
-- last attempt failed. No row when the queue is empty.
SELECT d.id, d.application, d.channel, d.recipient, d.status, d.idempotency_key,
       d.created_at, d.failure_reason, d.discarded_at, o.attempts, o.next_attempt_at,
       COALESCE((SELECT a.reason FROM delivery_attempts a WHERE a.delivery_id = d.id ORDER BY a.id DESC LIMIT 1), '')::text AS last_reason
FROM outbox o
JOIN deliveries d ON d.id = o.id
WHERE o.published_at IS NULL
ORDER BY o.created_at, o.id
LIMIT 1;

-- name: UpsertDomainCheck :exec
INSERT INTO sender_domain_checks (application, kind, domain, name, result, record, detail, checked_at)
VALUES (sqlc.arg(application), sqlc.arg(kind), sqlc.arg(domain), sqlc.arg(name), sqlc.arg(result),
        sqlc.arg(record), sqlc.arg(detail), sqlc.arg(checked_at))
ON CONFLICT (application, kind) DO UPDATE
   SET domain = EXCLUDED.domain, name = EXCLUDED.name, result = EXCLUDED.result,
       record = EXCLUDED.record, detail = EXCLUDED.detail, checked_at = EXCLUDED.checked_at;

-- name: ListDomainChecks :many
SELECT application, kind, domain, name, result, record, detail, checked_at
FROM sender_domain_checks
ORDER BY application, kind;

-- name: DeleteDomainChecks :exec
DELETE FROM sender_domain_checks WHERE application = sqlc.arg(application);
