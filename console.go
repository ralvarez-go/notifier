package notifier

import (
	"context"
	"time"
)

const (
	// AllApplications names the queue-state row that pauses every application.
	AllApplications = "*"
	// MaxBulk is the most deliveries one retry or discard may name.
	MaxBulk = 200
	// MaxExportRows is the most rows one CSV export returns.
	MaxExportRows = 10_000
)

// ReasonCount is a failure reason with how many deliveries failed for it.
type ReasonCount struct {
	Reason string
	Count  int
}

// BulkResult reports which ids a bulk action changed and which it left alone
// (unknown, not a dead letter, or already actioned), so a repeat is a no-op.
type BulkResult struct {
	// Reasons says why each skipped id was left alone, keyed by id.
	Reasons map[string]SkipReason
	Applied []string
	Skipped []string
}

// Skip records an id the action left alone and why.
func (r *BulkResult) Skip(id string, reason SkipReason) {
	r.Skipped = append(r.Skipped, id)
	if r.Reasons == nil {
		r.Reasons = make(map[string]SkipReason)
	}
	r.Reasons[id] = reason
}

// SkipReason says why a bulk action left an id alone.
type SkipReason string

const (
	// SkipNotFound means no delivery has that id.
	SkipNotFound SkipReason = "not_found"
	// SkipNotEligible means the delivery is not a dead letter the action applies to.
	SkipNotEligible SkipReason = "not_eligible"
	// SkipAlreadyApplied means the delivery was already retried or discarded.
	SkipAlreadyApplied SkipReason = "already_applied"
)

// ApplicationQueue is one application's slice of the delivery queue.
type ApplicationQueue struct {
	// Oldest is when the oldest pending job was recorded; zero when none.
	Oldest      time.Time
	Application string
	// Waiting is pending jobs not yet attempted; Retrying has been attempted.
	Waiting  int
	Retrying int
	// PreviousSentInWindow is the sends accepted in the window before it, for the delta.
	PreviousSentInWindow int
	// SentInWindow is the sends accepted in the throughput window the snapshot
	// was read with.
	SentInWindow int
	// ThroughputPerMin is SentInWindow averaged per minute, filled by Console.
	ThroughputPerMin float64
	// PreviousThroughputPerMin is PreviousSentInWindow averaged per minute.
	PreviousThroughputPerMin float64
	// Paused reports the application's own pause (the global pause is
	// QueueSnapshot.AllPaused).
	Paused bool
}

// QueueSnapshot is the queue state a store reads: every application that has a
// pending job, a pause row or a send in the window.
type QueueSnapshot struct {
	Applications []ApplicationQueue
	AllPaused    bool
}

// ApplicationStats counts one application's deliveries since a point in time.
type ApplicationStats struct {
	Reasons []ReasonCount
	Sent    int
	Failed  int
	Queued  int
}

// OldestJob is the pending job that has waited longest.
type OldestJob struct {
	// Delivery is the delivery the job sends, with its attempts and next attempt time.
	Delivery Delivery
	// LastReason is the short reason the last attempt failed; empty when it was never tried.
	LastReason string
}

// ConsoleStore is the persistence port of the operator console's investigation
// and control use cases. Like Inspector it is not scoped to one application, so
// only the console holds it. Its memory and Postgres implementations behave
// alike.
type ConsoleStore interface {
	// OldestJob returns the pending job that has waited longest, and whether the
	// queue has one.
	OldestJob(ctx context.Context) (OldestJob, bool, error)
	// Detail returns a delivery with its attempt timeline and payload metadata
	// (never the body), or a KindNotFound error. Meta.MaxAttempts is not set.
	Detail(ctx context.Context, id string) (DeliveryDetail, error)
	// DeadLetterReasons counts the dead letters (failed, not discarded) per
	// failure reason under the filter's application, channel and search, most
	// frequent first.
	DeadLetterReasons(ctx context.Context, filter AdminFilter) ([]ReasonCount, error)
	// RetryDeadLetters puts each dead letter back in the queue with a fresh job:
	// status queued, reason cleared, attempts reset to 0, due at now, and a
	// 'rescheduled' operator-retry marker on its timeline. Ids that are not dead
	// letters are skipped, so a repeat is a no-op.
	RetryDeadLetters(ctx context.Context, operator string, ids []string, now time.Time) (BulkResult, error)
	// DiscardDeadLetters sets discarded_at on each dead letter; the record stays
	// in the deliveries list. Ids that are not dead letters are skipped.
	DiscardDeadLetters(ctx context.Context, ids []string, now time.Time) (BulkResult, error)
	// QueueState reads the pending jobs, pause state and the sends accepted since
	// since, per application.
	QueueState(ctx context.Context, since, previousSince time.Time) (QueueSnapshot, error)
	// SetPaused pauses or resumes one application, or all of them when application
	// is AllApplications.
	SetPaused(ctx context.Context, application string, paused bool, by string, now time.Time) error
	// ResumeAll clears the global pause and every application's pause.
	ResumeAll(ctx context.Context, by string, now time.Time) error
	// FailureReasons counts the deliveries that failed in [from, to), counted when they
	// failed (the last failed attempt, or the creation time without one), per
	// reason; application empty means every application.
	FailureReasons(ctx context.Context, application string, from, to time.Time) (map[string]int, error)
	// ApplicationStats counts one application's deliveries created since since.
	ApplicationStats(ctx context.Context, application string, since time.Time) (ApplicationStats, error)
	// SaveDomainReport replaces an application's stored sender-domain check.
	SaveDomainReport(ctx context.Context, application string, report DomainReport) error
	// DomainReports returns the stored sender-domain check of every application that has one.
	DomainReports(ctx context.Context) (map[string]DomainReport, error)
	// Ping reports whether the store is reachable.
	Ping(ctx context.Context) error
}
