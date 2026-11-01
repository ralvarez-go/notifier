// Package memory is an in-memory notifier.Repository and notifier.Outbox, used
// by the conformance suite and local development. It mirrors the Postgres
// adapter, including leasing and application-scoped reads, and is safe for
// concurrent use.
package memory

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"go.ralvarez.dev/corekit"

	"go.ralvarez.dev/notifier"
)

// Repository stores deliveries and their outbox jobs in maps.
type Repository struct {
	byID     map[string]notifier.Delivery
	byKey    map[string]string
	jobs     map[string]*job
	attempts map[string][]notifier.AttemptRecord
	// paused is the set of paused applications; notifier.AllApplications pauses all.
	paused map[string]bool
	// domainReports is each application's last sender-domain check.
	domainReports map[string]notifier.DomainReport
	// senders are the sender settings saved in the console.
	senders map[string]notifier.SenderSettings
	// events is the outcome event outbox, in the order the events happened.
	events []*eventRow
	// record events only when WithEvents was called, like the Postgres store.
	recordEvents bool
	mu           sync.Mutex
}

// job is one outbox entry.
type job struct {
	nextAt  time.Time
	payload notifier.Payload
	// token is the claim's lease token; empty when the job is not awaiting a
	// handover.
	token    string
	attempts int
	done     bool
}

// Repository implements both persistence ports.
var (
	_ notifier.Repository = (*Repository)(nil)
	_ notifier.Outbox     = (*Repository)(nil)
)

// NewRepository returns an empty in-memory repository.
func NewRepository() *Repository {
	return &Repository{
		byID:  make(map[string]notifier.Delivery),
		byKey: make(map[string]string),
		jobs:  make(map[string]*job),

		attempts: make(map[string][]notifier.AttemptRecord),
		paused:   make(map[string]bool),
	}
}

// Get returns the application's delivery, or a KindNotFound error.
func (r *Repository) Get(_ context.Context, application, id string) (notifier.Delivery, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	delivery, ok := r.byID[id]
	if !ok || delivery.Application != application {
		return notifier.Delivery{}, corekit.New(corekit.KindNotFound, errors.New("delivery not found"))
	}

	return delivery, nil
}

// FindByKey returns the delivery for (application, idempotency key), if any.
func (r *Repository) FindByKey(_ context.Context, application, key string) (notifier.Delivery, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	id, ok := r.byKey[keyID(application, key)]
	if !ok {
		return notifier.Delivery{}, false, nil
	}

	return r.byID[id], true, nil
}

// List returns one page of the application's deliveries, ordered by id.
func (r *Repository) List(
	_ context.Context, application string, filter notifier.ListFilter, page notifier.Page,
) (notifier.PageResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	all := make([]notifier.Delivery, 0, len(r.byID))
	for _, delivery := range r.byID {
		if delivery.Application == application && matches(delivery, filter) {
			all = append(all, delivery)
		}
	}
	slices.SortFunc(all, func(a, b notifier.Delivery) int { return cmp.Compare(a.ID, b.ID) })

	start := 0
	if page.Cursor != "" {
		start = len(all)
		for i, delivery := range all {
			if delivery.ID > page.Cursor {
				start = i

				break
			}
		}
	}
	end := min(start+page.Size, len(all))
	items := all[start:end]

	nextCursor := ""
	if end < len(all) && len(items) > 0 {
		nextCursor = items[len(items)-1].ID
	}

	return notifier.PageResult{Deliveries: items, NextCursor: nextCursor}, nil
}

// Enqueue stores a queued delivery and its job, or returns KindConflict when
// the idempotency key is taken.
func (r *Repository) Enqueue(
	_ context.Context, delivery notifier.Delivery, payload notifier.Payload,
) (notifier.Delivery, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	key := keyID(delivery.Application, delivery.IdempotencyKey)
	if _, taken := r.byKey[key]; taken {
		return notifier.Delivery{}, corekit.New(corekit.KindConflict, errors.New("idempotency key already used"))
	}

	r.byID[delivery.ID] = delivery
	r.byKey[key] = delivery.ID
	r.jobs[delivery.ID] = &job{payload: payload} // a zero nextAt is due immediately

	return delivery, nil
}

// Claim leases up to limit due jobs, oldest first.
func (r *Repository) Claim(ctx context.Context, now time.Time, limit int, lease time.Duration) ([]notifier.Job, error) {
	return r.ClaimToken(ctx, now, "", limit, lease)
}

// ClaimToken leases up to limit due jobs of the channel (every channel when it
// is empty), oldest first, stamping each with a fresh lease token.
func (r *Repository) ClaimToken(
	_ context.Context, now time.Time, channel notifier.Channel, limit int, lease time.Duration,
) ([]notifier.Job, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	due := make([]string, 0, len(r.jobs))
	for id, j := range r.jobs {
		delivery := r.byID[id]
		if j.done || j.nextAt.After(now) || r.isPaused(delivery.Application) {
			continue
		}
		if channel != "" && delivery.Channel != channel {
			continue
		}
		due = append(due, id)
	}
	slices.Sort(due) // ids are UUIDv7: lexical order is creation order
	if len(due) > limit {
		due = due[:limit]
	}

	claimed := make([]notifier.Job, 0, len(due))
	for _, id := range due {
		j := r.jobs[id]
		j.nextAt = now.Add(lease)
		j.token = uuid.NewString()
		claimed = append(claimed, notifier.Job{
			Delivery: r.byID[id], Payload: j.payload, Attempts: j.attempts, Token: j.token,
		})
	}

	return claimed, nil
}

// Acquire swaps a claim's token for a send lease; a stale token is not acquired.
func (r *Repository) Acquire(
	_ context.Context, id, token string, now time.Time, lease time.Duration,
) (notifier.Job, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	j, ok := r.jobs[id]
	if !ok || j.done || token == "" || j.token != token {
		return notifier.Job{}, false, nil
	}
	j.token = ""
	j.nextAt = now.Add(lease)

	return notifier.Job{Delivery: r.byID[id], Payload: j.payload, Attempts: j.attempts}, true, nil
}

// Finish settles the delivery, retires its job and records the attempt.
func (r *Repository) Finish(
	_ context.Context, id string, status notifier.Status, attempts int, attempt notifier.Attempt,
) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	j, ok := r.jobs[id]
	if !ok {
		return corekit.New(corekit.KindNotFound, errors.New("job not found"))
	}
	if j.done {
		// A repeat changes nothing and announces nothing.
		return nil
	}
	j.done = true
	j.token = ""
	j.attempts = attempts

	delivery := r.byID[id]
	delivery.Status = status
	delivery.FailureReason = attempt.Reason
	r.byID[id] = delivery

	outcome := notifier.OutcomeSent
	if status == notifier.StatusFailed {
		outcome = notifier.OutcomeFailed
	}
	r.record(id, attempts, outcome, attempt, time.Time{})

	return r.recordFinish(delivery, status, attempts, attempt)
}

// Reschedule keeps the job pending for another attempt at next and records the
// attempt.
func (r *Repository) Reschedule(
	_ context.Context, id string, attempts int, next time.Time, attempt notifier.Attempt,
) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	j, ok := r.jobs[id]
	if !ok {
		return corekit.New(corekit.KindNotFound, errors.New("job not found"))
	}
	if j.done {
		// A worker that outlived its lease reports after another one finished the
		// job: nothing to reschedule, and no attempt to record against a settled
		// delivery.
		return nil
	}
	j.attempts = attempts
	j.nextAt = next
	j.token = ""
	r.record(id, attempts, notifier.OutcomeRescheduled, attempt, next)

	return nil
}

// Defer pushes a pending job's due time out without counting an attempt.
func (r *Repository) Defer(_ context.Context, id string, next time.Time) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if j, ok := r.jobs[id]; ok && !j.done {
		j.nextAt = next
		j.token = ""
	}

	return nil
}

// SentSince counts the sends the channel accepted for the application since since.
func (r *Repository) SentSince(
	_ context.Context, application string, channel notifier.Channel, since time.Time,
) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	n := 0
	for id, rows := range r.attempts {
		delivery := r.byID[id]
		if delivery.Application != application || delivery.Channel != channel {
			continue
		}
		for _, row := range rows {
			if row.Outcome == notifier.OutcomeSent && !row.StartedAt.Before(since) {
				n++
			}
		}
	}

	return n, nil
}

// record appends an attempt row to a delivery's timeline. The caller holds the lock.
func (r *Repository) record(
	id string, no int, outcome notifier.AttemptOutcome, attempt notifier.Attempt, next time.Time,
) {
	started := attempt.StartedAt
	if started.IsZero() {
		started = time.Now().UTC()
	}
	rowID, _ := uuid.NewV7()
	r.attempts[id] = append(r.attempts[id], notifier.AttemptRecord{
		ID: rowID.String(), No: no, StartedAt: started.UTC(), Took: attempt.Took,
		Outcome: outcome, Reason: attempt.Reason, NextAttemptAt: next,
	})
}

// isPaused reports whether the application, or every application, is paused.
func (r *Repository) isPaused(application string) bool {
	return r.paused[notifier.AllApplications] || r.paused[application]
}

// keyID builds the idempotency index key.
func keyID(application, key string) string {
	return application + "\x00" + key
}

// matchesAdmin reports whether a delivery passes the operator filter.
func matchesAdmin(delivery notifier.Delivery, filter notifier.AdminFilter) bool {
	if filter.Application != "" && delivery.Application != filter.Application {
		return false
	}
	if !filter.From.IsZero() && delivery.CreatedAt.Before(filter.From) {
		return false
	}
	if !filter.To.IsZero() && !delivery.CreatedAt.Before(filter.To) {
		return false
	}
	if len(filter.States) > 0 && !notifier.Has(filter.States, delivery) {
		return false
	}
	if filter.DeadLetter && !isDeadLetter(delivery) {
		return false
	}
	if filter.Search != "" && !containsFold(delivery, filter.Search) {
		return false
	}

	return matches(delivery, filter.ListFilter)
}

// isDeadLetter reports a failed delivery an operator has not discarded.
func isDeadLetter(delivery notifier.Delivery) bool {
	return delivery.Status == notifier.StatusFailed && delivery.DiscardedAt.IsZero()
}

// containsFold reports whether the recipient, key or id contains text, ignoring
// case, the match the Postgres ILIKE search makes.
func containsFold(delivery notifier.Delivery, text string) bool {
	needle := strings.ToLower(text)

	return strings.Contains(strings.ToLower(delivery.Recipient), needle) ||
		strings.Contains(strings.ToLower(delivery.IdempotencyKey), needle) ||
		strings.Contains(strings.ToLower(delivery.ID), needle)
}

// matches reports whether a delivery passes the filter.
func matches(delivery notifier.Delivery, filter notifier.ListFilter) bool {
	return (filter.Status == "" || delivery.Status == filter.Status) &&
		(filter.Channel == "" || delivery.Channel == filter.Channel) &&
		(filter.FailureReason == "" || delivery.FailureReason == filter.FailureReason)
}
