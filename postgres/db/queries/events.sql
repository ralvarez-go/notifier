-- name: InsertEvent :exec
INSERT INTO event_outbox (
    event_id, kind, aggregate_id, application, channel, idempotency_key,
    attempts, reason, operator_id, occurred_at
) VALUES (
    sqlc.arg(event_id), sqlc.arg(kind), sqlc.arg(aggregate_id), sqlc.arg(application),
    sqlc.arg(channel), sqlc.arg(idempotency_key), sqlc.arg(attempts), sqlc.arg(reason),
    sqlc.arg(operator_id), sqlc.arg(occurred_at)
);

-- name: DeliveryForEvent :one
-- The identifying fields an outcome event carries. Never the recipient.
SELECT application, channel, idempotency_key
FROM deliveries
WHERE id = sqlc.arg(id);

-- name: ClaimEvents :many
-- Lease up to batch due events for one relay. An event is skipped while an earlier
-- event of the same delivery is still unpublished, so a delivery's events reach the
-- broker in order even with several relays; SKIP LOCKED lets relays claim without
-- waiting on each other.
WITH due AS (
    SELECT e.event_id
      FROM event_outbox e
     WHERE e.published_at IS NULL
       AND e.failed_at IS NULL
       AND e.next_attempt_at <= sqlc.arg(now)
       AND NOT EXISTS (
           SELECT 1
             FROM event_outbox earlier
            WHERE earlier.aggregate_id = e.aggregate_id
              AND earlier.published_at IS NULL
              AND (earlier.occurred_at, earlier.event_id) < (e.occurred_at, e.event_id)
       )
     ORDER BY e.occurred_at, e.event_id
     LIMIT sqlc.arg(batch)
       FOR UPDATE SKIP LOCKED
)
UPDATE event_outbox o
   SET next_attempt_at = sqlc.arg(leased_until)
  FROM due
 WHERE o.event_id = due.event_id
RETURNING o.event_id, o.kind, o.aggregate_id, o.application, o.channel,
          o.idempotency_key, o.attempts, o.reason, o.operator_id, o.occurred_at,
          o.publish_tries;

-- name: MarkEventPublished :execrows
UPDATE event_outbox
   SET published_at = sqlc.arg(at)
 WHERE event_id = sqlc.arg(event_id) AND published_at IS NULL;

-- name: RescheduleEvent :execrows
UPDATE event_outbox
   SET publish_tries = publish_tries + 1, next_attempt_at = sqlc.arg(next_attempt_at)
 WHERE event_id = sqlc.arg(event_id) AND published_at IS NULL;

-- name: ParkEvent :execrows
-- Marks an event that can never be published. An operator retries it after the fix.
UPDATE event_outbox
   SET failed_at = sqlc.arg(at),
       failure_reason = sqlc.arg(reason),
       publish_tries = publish_tries + 1,
       next_attempt_at = sqlc.arg(at)
 WHERE event_id = sqlc.arg(event_id) AND published_at IS NULL AND failed_at IS NULL;

-- name: RetryFailedEvent :execrows
-- Gives a parked event a fresh set of publish tries, due now.
UPDATE event_outbox
   SET failed_at = NULL,
       failure_reason = '',
       publish_tries = 0,
       next_attempt_at = sqlc.arg(next)
 WHERE event_id = sqlc.arg(event_id) AND published_at IS NULL AND failed_at IS NOT NULL;

-- name: FailedEvents :many
-- The parked events, oldest failure first, for the operator console.
SELECT event_id, kind, aggregate_id, application, channel, occurred_at,
       failed_at, failure_reason, publish_tries
FROM event_outbox
WHERE failed_at IS NOT NULL AND published_at IS NULL
ORDER BY failed_at, event_id
LIMIT sqlc.arg(batch);

-- name: EventBacklog :one
-- Unpublished events whose age is the oldest waiting one (the epoch when none),
-- and how many are parked (they are not waiting: no retry will publish them
-- until an operator acts).
SELECT count(*) FILTER (WHERE failed_at IS NULL)::bigint AS unpublished,
       count(*) FILTER (WHERE failed_at IS NOT NULL)::bigint AS failed,
       COALESCE(
           min(occurred_at) FILTER (WHERE failed_at IS NULL),
           'epoch'::timestamptz
       )::timestamptz AS oldest
FROM event_outbox
WHERE published_at IS NULL;

-- name: PruneEvents :execrows
DELETE FROM event_outbox o
WHERE o.event_id IN (
    SELECT p.event_id FROM event_outbox p
     WHERE p.published_at IS NOT NULL AND p.published_at < sqlc.arg(before)
     ORDER BY p.published_at
     LIMIT sqlc.arg(batch)
);
