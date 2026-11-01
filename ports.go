package notifier

import (
	"context"
	"time"
)

// Repository is the persistence port the request path uses. Its implementations
// return *corekit.Error values so every transport maps them to the same code.
// Reads are scoped to an application: another application's delivery is not
// found, never forbidden, so its existence is not disclosed.
type Repository interface {
	// Get returns the application's delivery, or a KindNotFound error.
	Get(ctx context.Context, application, id string) (Delivery, error)
	// FindByKey returns the delivery for (application, idempotency key) and
	// whether one existed, for idempotent send.
	FindByKey(ctx context.Context, application, key string) (Delivery, bool, error)
	// List returns one page of the application's deliveries that match the
	// filter, ordered by id.
	List(ctx context.Context, application string, filter ListFilter, page Page) (PageResult, error)
	// Enqueue stores a queued delivery and its outbox job in one transaction,
	// so a send is either fully accepted or not at all. It returns a
	// KindConflict error when (application, idempotency key) already exists.
	Enqueue(ctx context.Context, delivery Delivery, payload Payload) (Delivery, error)
}

// Outbox is the persistence port the delivery worker uses. It is safe for
// several workers (or replicas) to claim from at once: a claimed job is leased
// and invisible to the others until the lease expires.
type Outbox interface {
	// Claim leases up to limit jobs that are due at now for lease, oldest
	// first. A job that is neither finished nor rescheduled before its lease
	// expires becomes claimable again. A paused application's jobs are skipped
	// (they stay pending, never dropped).
	Claim(ctx context.Context, now time.Time, limit int, lease time.Duration) ([]Job, error)
	// ClaimToken is Claim for one channel (the empty channel means every
	// channel). Every claimed job carries a fresh lease token, the capability a
	// dispatcher hands to whoever will send it.
	ClaimToken(ctx context.Context, now time.Time, channel Channel, limit int, lease time.Duration) ([]Job, error)
	// Acquire turns a claim into a send lease: it succeeds only while token is
	// still the job's current lease token and the job is pending, consumes the
	// token and extends the lease to now+lease. A stale, replayed or duplicate
	// token is not acquired (false, nil), so no second send can start.
	Acquire(ctx context.Context, id, token string, now time.Time, lease time.Duration) (Job, bool, error)
	// Finish records the final outcome: it sets the delivery's status and
	// failure reason (attempt.Reason), retires the job and writes the attempt
	// row, in one transaction. status is StatusSent or StatusFailed.
	Finish(ctx context.Context, id string, status Status, attempts int, attempt Attempt) error
	// Reschedule keeps the job pending for another attempt at next and writes the
	// attempt row, in one transaction.
	Reschedule(ctx context.Context, id string, attempts int, next time.Time, attempt Attempt) error
	// Defer pushes a pending job's due time out to next without counting an
	// attempt or writing an attempt row (rate limits).
	Defer(ctx context.Context, id string, next time.Time) error
	// SentSince counts the sends the channel accepted for the application since
	// since, the usage the rate limits are checked against.
	SentSince(ctx context.Context, application string, channel Channel, since time.Time) (int, error)
}

// Pruner removes finished deliveries (and their retired jobs) that are older
// than the retention window. Deleting a delivery also forgets its idempotency
// key, so the window must outlast any caller's retry horizon.
type Pruner interface {
	// PruneDeliveries deletes up to limit finished deliveries created before
	// before and returns how many it removed. A delivery still queued is kept.
	PruneDeliveries(ctx context.Context, before time.Time, limit int) (int, error)
}

// EmailSender delivers one email for an application. The production adapter
// wraps go.ralvarez.dev/email. An error that reports IsPermanent() is not
// retried.
type EmailSender interface {
	// SendEmail delivers the email or returns why it could not.
	SendEmail(ctx context.Context, application string, message EmailMessage) error
}

// PushSender delivers one web push message for an application. The production
// adapter wraps go.ralvarez.dev/webpush. An error that reports
// IsPermanent() is not retried.
type PushSender interface {
	// SendPush delivers the push message or returns why it could not.
	SendPush(ctx context.Context, application string, message PushMessage) error
}
