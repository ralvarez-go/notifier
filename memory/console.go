package memory

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"go.ralvarez.dev/corekit"

	"go.ralvarez.dev/notifier"
)

// Repository is also the operator console's store.
var _ notifier.ConsoleStore = (*Repository)(nil)

// Detail returns a delivery with its attempt timeline and payload metadata. The
// body is never copied out.
func (r *Repository) Detail(_ context.Context, id string) (notifier.DeliveryDetail, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	delivery, ok := r.byID[id]
	if !ok {
		return notifier.DeliveryDetail{}, corekit.New(corekit.KindNotFound, errors.New("delivery not found"))
	}

	meta := notifier.PayloadMeta{Channel: delivery.Channel, IdempotencyKey: delivery.IdempotencyKey}
	if j, hasJob := r.jobs[id]; hasJob {
		encoded, _ := json.Marshal(j.payload)
		meta.SizeBytes = len(encoded)
		meta.AttemptsUsed = j.attempts
		if !j.done {
			meta.NextRetryAt = j.nextAt
		}
	}

	attempts := slices.Clone(r.attempts[id])
	slices.SortFunc(attempts, func(a, b notifier.AttemptRecord) int { return cmp.Compare(a.ID, b.ID) })

	return notifier.DeliveryDetail{Delivery: delivery, Meta: meta, Attempts: attempts}, nil
}

// DeadLetterReasons counts the dead letters per failure reason, most frequent first.
func (r *Repository) DeadLetterReasons(_ context.Context, filter notifier.AdminFilter) ([]notifier.ReasonCount, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	filter.DeadLetter = true
	filter.ListFilter = notifier.ListFilter{}
	counts := make(map[string]int)
	for _, delivery := range r.byID {
		if matchesAdmin(delivery, filter) {
			counts[delivery.FailureReason]++
		}
	}

	out := make([]notifier.ReasonCount, 0, len(counts))
	for reason, n := range counts {
		out = append(out, notifier.ReasonCount{Reason: reason, Count: n})
	}
	slices.SortFunc(out, func(a, b notifier.ReasonCount) int {
		return cmp.Or(cmp.Compare(b.Count, a.Count), cmp.Compare(a.Reason, b.Reason))
	})

	return out, nil
}

// RetryDeadLetters puts each dead letter back in the queue with its attempts reset.
func (r *Repository) RetryDeadLetters(
	_ context.Context, operator string, ids []string, now time.Time,
) (notifier.BulkResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	var result notifier.BulkResult
	for _, id := range ids {
		delivery, ok := r.byID[id]
		j := r.jobs[id]
		if !ok || j == nil || !isDeadLetter(delivery) {
			result.Skip(id, r.skipReason(id, ok, delivery, false))

			continue
		}

		delivery.Status = notifier.StatusQueued
		delivery.FailureReason = ""
		r.byID[id] = delivery
		j.done, j.attempts, j.nextAt = false, 0, now

		r.record(id, 0, notifier.OutcomeRescheduled,
			notifier.Attempt{StartedAt: now, Reason: notifier.ReasonOperatorRetry}, now)
		if err := r.recordRetry(delivery, operator, now); err != nil {
			return notifier.BulkResult{}, err
		}
		result.Applied = append(result.Applied, id)
	}

	return result, nil
}

// DiscardDeadLetters sets discarded_at on each dead letter.
func (r *Repository) DiscardDeadLetters(_ context.Context, ids []string, now time.Time) (notifier.BulkResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	var result notifier.BulkResult
	for _, id := range ids {
		delivery, ok := r.byID[id]
		if !ok || !isDeadLetter(delivery) {
			result.Skip(id, r.skipReason(id, ok, delivery, true))

			continue
		}

		delivery.DiscardedAt = now.UTC()
		r.byID[id] = delivery
		result.Applied = append(result.Applied, id)
	}

	return result, nil
}

// skipReason says why a bulk action left a delivery alone. The caller holds the lock.
func (r *Repository) skipReason(id string, found bool, delivery notifier.Delivery, discard bool) notifier.SkipReason {
	switch {
	case !found:
		return notifier.SkipNotFound
	case discard && !delivery.DiscardedAt.IsZero():
		return notifier.SkipAlreadyApplied
	case !discard && delivery.Status != notifier.StatusFailed && r.retried(id):
		return notifier.SkipAlreadyApplied
	default:
		return notifier.SkipNotEligible
	}
}

// retried reports whether an operator retry marker is on the delivery's timeline.
func (r *Repository) retried(id string) bool {
	for _, row := range r.attempts[id] {
		if row.Reason == notifier.ReasonOperatorRetry {
			return true
		}
	}

	return false
}

// QueueState reads the pending jobs, pause state and recent sends per application.
func (r *Repository) QueueState(_ context.Context, since, previousSince time.Time) (notifier.QueueSnapshot, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	byApp := make(map[string]*notifier.ApplicationQueue)
	entry := func(application string) *notifier.ApplicationQueue {
		if byApp[application] == nil {
			byApp[application] = &notifier.ApplicationQueue{Application: application}
		}

		return byApp[application]
	}

	for id, j := range r.jobs {
		if j.done {
			continue
		}
		delivery := r.byID[id]
		app := entry(delivery.Application)
		if j.attempts > 0 {
			app.Retrying++
		} else {
			app.Waiting++
		}
		if app.Oldest.IsZero() || delivery.CreatedAt.Before(app.Oldest) {
			app.Oldest = delivery.CreatedAt
		}
	}
	for id, rows := range r.attempts {
		for _, row := range rows {
			if row.Outcome != notifier.OutcomeSent {
				continue
			}
			switch {
			case !row.StartedAt.Before(since):
				entry(r.byID[id].Application).SentInWindow++
			case !row.StartedAt.Before(previousSince):
				entry(r.byID[id].Application).PreviousSentInWindow++
			}
		}
	}

	snapshot := notifier.QueueSnapshot{AllPaused: r.paused[notifier.AllApplications]}
	for application, paused := range r.paused {
		if paused && application != notifier.AllApplications {
			entry(application).Paused = true
		}
	}
	for _, app := range byApp {
		snapshot.Applications = append(snapshot.Applications, *app)
	}
	slices.SortFunc(snapshot.Applications, func(a, b notifier.ApplicationQueue) int {
		return cmp.Compare(a.Application, b.Application)
	})

	return snapshot, nil
}

// SetPaused pauses or resumes one application, or all of them.
func (r *Repository) SetPaused(_ context.Context, application string, paused bool, _ string, _ time.Time) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.paused[application] = paused

	return nil
}

// ResumeAll clears the global pause and every application's pause.
func (r *Repository) ResumeAll(_ context.Context, _ string, _ time.Time) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	clear(r.paused)

	return nil
}

// FailureReasons counts the deliveries created in [from, to) that failed, by reason.
func (r *Repository) FailureReasons(
	_ context.Context, application string, from, to time.Time,
) (map[string]int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	out := make(map[string]int)
	for id, delivery := range r.byID {
		failedAt := r.failedAt(id, delivery)
		if delivery.Status != notifier.StatusFailed || failedAt.Before(from) || !failedAt.Before(to) {
			continue
		}
		if application == "" || delivery.Application == application {
			out[delivery.FailureReason]++
		}
	}

	return out, nil
}

// failedAt is when a failed delivery failed: the start of its last failed attempt, or its
// creation time when none was recorded. The caller holds the lock.
func (r *Repository) failedAt(id string, delivery notifier.Delivery) time.Time {
	failedAt := delivery.CreatedAt
	found := false
	for _, row := range r.attempts[id] {
		if row.Outcome == notifier.OutcomeFailed && (!found || row.StartedAt.After(failedAt)) {
			failedAt, found = row.StartedAt, true
		}
	}

	return failedAt
}

// ApplicationStats counts one application's deliveries created since since.
func (r *Repository) ApplicationStats(
	_ context.Context, application string, since time.Time,
) (notifier.ApplicationStats, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	var stats notifier.ApplicationStats
	reasons := make(map[string]int)
	for _, delivery := range r.byID {
		if delivery.Application != application || delivery.CreatedAt.Before(since) {
			continue
		}
		switch delivery.Status {
		case notifier.StatusSent:
			stats.Sent++
		case notifier.StatusQueued:
			stats.Queued++
		case notifier.StatusFailed:
			stats.Failed++
			reasons[delivery.FailureReason]++
		}
	}
	for reason, n := range reasons {
		stats.Reasons = append(stats.Reasons, notifier.ReasonCount{Reason: reason, Count: n})
	}
	slices.SortFunc(stats.Reasons, func(a, b notifier.ReasonCount) int {
		return cmp.Or(cmp.Compare(b.Count, a.Count), cmp.Compare(a.Reason, b.Reason))
	})

	return stats, nil
}

// SaveDomainReport replaces an application's stored sender-domain check.
func (r *Repository) SaveDomainReport(_ context.Context, application string, report notifier.DomainReport) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.domainReports == nil {
		r.domainReports = make(map[string]notifier.DomainReport)
	}
	report.Checks = slices.Clone(report.Checks)
	r.domainReports[application] = report

	return nil
}

// DomainReports returns the stored sender-domain check of every application that has one.
func (r *Repository) DomainReports(context.Context) (map[string]notifier.DomainReport, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	out := make(map[string]notifier.DomainReport, len(r.domainReports))
	for application, report := range r.domainReports {
		report.Checks = slices.Clone(report.Checks)
		out[application] = report
	}

	return out, nil
}

// Ping reports that the in-memory store is always reachable.
func (r *Repository) Ping(context.Context) error {
	return nil
}

// OldestJob returns the pending job that has waited longest.
func (r *Repository) OldestJob(_ context.Context) (notifier.OldestJob, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	var oldest notifier.Delivery
	var found bool
	for id, j := range r.jobs {
		if j.done {
			continue
		}
		delivery := r.byID[id]
		if !found || delivery.CreatedAt.Before(oldest.CreatedAt) || (delivery.CreatedAt.Equal(oldest.CreatedAt) && delivery.ID < oldest.ID) {
			oldest, found = delivery, true
		}
	}
	if !found {
		return notifier.OldestJob{}, false, nil
	}

	j := r.jobs[oldest.ID]
	oldest.Attempts = j.attempts
	oldest.NextAttemptAt = cmp.Or(j.nextAt, oldest.CreatedAt)
	last := ""
	if records := r.attempts[oldest.ID]; len(records) > 0 {
		sorted := slices.Clone(records)
		slices.SortFunc(sorted, func(a, b notifier.AttemptRecord) int { return cmp.Compare(a.ID, b.ID) })
		last = sorted[len(sorted)-1].Reason
	}

	return notifier.OldestJob{Delivery: oldest, LastReason: last}, true, nil
}

// ListSenders returns the sender settings saved in the console, ordered by application.
func (r *Repository) ListSenders(context.Context) ([]notifier.SenderSettings, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	out := make([]notifier.SenderSettings, 0, len(r.senders))
	for _, settings := range r.senders {
		out = append(out, settings)
	}
	slices.SortFunc(out, func(a, b notifier.SenderSettings) int { return strings.Compare(a.Application, b.Application) })

	return out, nil
}

// PutSender creates or replaces an application's saved sender settings.
func (r *Repository) PutSender(_ context.Context, settings notifier.SenderSettings) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.senders == nil {
		r.senders = make(map[string]notifier.SenderSettings)
	}
	r.senders[settings.Application] = settings

	return nil
}

// DeleteSender removes an application's saved sender settings, reporting whether there were any.
func (r *Repository) DeleteSender(_ context.Context, application string) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	_, ok := r.senders[application]
	delete(r.senders, application)

	return ok, nil
}
