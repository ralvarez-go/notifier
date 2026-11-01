-- name: InsertOutbox :exec
INSERT INTO outbox (id, topic, payload)
VALUES (sqlc.arg(id), sqlc.arg(topic), sqlc.arg(payload));

-- name: ClaimOutbox :many
-- Lease up to batch due jobs for one worker: SKIP LOCKED lets several workers
-- (or replicas) claim without waiting on each other, and pushing
-- next_attempt_at out makes a claimed job invisible until the lease expires. A
-- paused application (or the '*' row, which pauses all) is skipped, never dropped.
-- Every claim stamps a fresh lease_token, the capability AcquireOutbox checks. A
-- null channel claims every channel.
WITH due AS (
    SELECT ob.id
      FROM outbox ob
      JOIN deliveries dl ON dl.id = ob.id
     WHERE ob.published_at IS NULL
       AND ob.next_attempt_at <= sqlc.arg(now)
       AND (sqlc.narg(channel)::text IS NULL OR ob.topic = sqlc.narg(channel)::text)
       AND NOT EXISTS (
           SELECT 1
             FROM application_queue_state s
            WHERE s.paused AND s.application IN (dl.application, '*'))
     ORDER BY ob.next_attempt_at, ob.id
     LIMIT sqlc.arg(batch)
       FOR UPDATE OF ob SKIP LOCKED
), claimed AS (
    UPDATE outbox o
       SET next_attempt_at = sqlc.arg(leased_until), lease_token = gen_random_uuid()
      FROM due
     WHERE o.id = due.id
    RETURNING o.id, o.payload, o.attempts, o.lease_token
)
SELECT c.id, c.payload, c.attempts, c.lease_token,
       d.application, d.channel, d.recipient, d.status,
       d.idempotency_key, d.created_at, d.failure_reason
  FROM claimed c
  JOIN deliveries d ON d.id = c.id
 ORDER BY c.id;

-- name: FinishOutbox :execrows
UPDATE outbox
   SET published_at = now(), attempts = sqlc.arg(attempts), lease_token = NULL
 WHERE id = sqlc.arg(id) AND published_at IS NULL;

-- name: RescheduleOutbox :execrows
UPDATE outbox
   SET attempts = sqlc.arg(attempts), next_attempt_at = sqlc.arg(next_attempt_at), lease_token = NULL
 WHERE id = sqlc.arg(id) AND published_at IS NULL;

-- name: DeferOutbox :execrows
-- Push a pending job's due time out without counting an attempt (rate limits, a
-- failed handover). It also voids any outstanding lease_token.
UPDATE outbox
   SET next_attempt_at = sqlc.arg(next_attempt_at), lease_token = NULL
 WHERE id = sqlc.arg(id) AND published_at IS NULL;

-- name: AcquireOutbox :one
-- Swap a claim's lease_token for a send lease. It matches only while the token is
-- still the current one on a pending job; the token is consumed, so a duplicate
-- or stale handover finds no row.
WITH acquired AS (
    UPDATE outbox o
       SET lease_token = NULL, next_attempt_at = sqlc.arg(leased_until)
     WHERE o.id = sqlc.arg(job_id)
       AND o.lease_token = sqlc.arg(token)
       AND o.published_at IS NULL
    RETURNING o.id, o.payload, o.attempts
)
SELECT a.id, a.payload, a.attempts,
       d.application, d.channel, d.recipient, d.status,
       d.idempotency_key, d.created_at, d.failure_reason
  FROM acquired a
  JOIN deliveries d ON d.id = a.id;
