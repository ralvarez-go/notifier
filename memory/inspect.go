package memory

import (
	"cmp"
	"context"
	"slices"
	"time"

	"go.ralvarez.dev/notifier"
)

// Repository is also the operator console's read-only inspector.
var _ notifier.Inspector = (*Repository)(nil)

// ListAll returns one page of deliveries across applications, newest first.
func (r *Repository) ListAll(
	_ context.Context, filter notifier.AdminFilter, page notifier.Page,
) (notifier.PageResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	all := r.matching(filter)
	// ids are UUIDv7: descending id is newest first.
	slices.SortFunc(all, func(a, b notifier.Delivery) int { return cmp.Compare(b.ID, a.ID) })

	start := 0
	if page.Cursor != "" {
		start = len(all)
		for i, delivery := range all {
			if delivery.ID < page.Cursor {
				start = i

				break
			}
		}
	}
	end := min(start+page.Size, len(all))
	items := all[start:end]

	next := ""
	if end < len(all) && len(items) > 0 {
		next = items[len(items)-1].ID
	}

	return notifier.PageResult{Deliveries: items, NextCursor: next}, nil
}

// matching returns the deliveries the filter keeps, each with its job's attempts
// and next attempt time, as the Postgres listing does. The caller holds the lock.
func (r *Repository) matching(filter notifier.AdminFilter) []notifier.Delivery {
	all := make([]notifier.Delivery, 0, len(r.byID))
	for _, delivery := range r.byID {
		if j := r.jobs[delivery.ID]; j != nil {
			delivery.Attempts = j.attempts
			if delivery.Status == notifier.StatusQueued {
				// A job never scheduled is due as soon as it was accepted, as in Postgres.
				delivery.NextAttemptAt = cmp.Or(j.nextAt, delivery.CreatedAt)
			}
		}
		if matchesAdmin(delivery, filter) {
			all = append(all, delivery)
		}
	}

	return all
}

// CountAll counts the deliveries the filter matches, up to notifier.MaxCount.
func (r *Repository) CountAll(_ context.Context, filter notifier.AdminFilter) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	return min(len(r.matching(filter)), notifier.MaxCount), nil
}

// Outcomes counts what finished in [from, to): sends by the time of the send, failures by
// the time of the last failed attempt.
func (r *Repository) Outcomes(_ context.Context, from, to time.Time) (notifier.Outcomes, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	out := notifier.Outcomes{FailureReasons: make(map[string]int), Applications: make(map[string]notifier.ApplicationOutcome)}
	byDay := make(map[string]*notifier.DayCount)
	day := func(at time.Time) *notifier.DayCount {
		key := at.UTC().Format("2006-01-02")
		if byDay[key] == nil {
			byDay[key] = &notifier.DayCount{Day: key}
		}

		return byDay[key]
	}
	inWindow := func(at time.Time) bool { return !at.Before(from) && at.Before(to) }
	byApplication := func(application string, sent, failed int) {
		app := out.Applications[application]
		app.Sent += sent
		app.Failed += failed
		out.Applications[application] = app
	}

	for id, rows := range r.attempts {
		for _, row := range rows {
			if row.Outcome == notifier.OutcomeSent && inWindow(row.StartedAt) {
				day(row.StartedAt).Sent++
				out.Sent++
				byApplication(r.byID[id].Application, 1, 0)
			}
		}
		delivery := r.byID[id]
		if failedAt := r.failedAt(id, delivery); delivery.Status == notifier.StatusFailed && inWindow(failedAt) {
			day(failedAt).Failed++
			out.Failed++
			out.FailureReasons[delivery.FailureReason]++
			byApplication(delivery.Application, 0, 1)
		}
	}
	for id, delivery := range r.byID {
		if _, hasAttempts := r.attempts[id]; hasAttempts || delivery.Status != notifier.StatusFailed {
			continue
		}
		if inWindow(delivery.CreatedAt) {
			day(delivery.CreatedAt).Failed++
			out.Failed++
			out.FailureReasons[delivery.FailureReason]++
			byApplication(delivery.Application, 0, 1)
		}
	}
	out.Daily = notifier.DaySeries(byDay, from, to)

	return out, nil
}

// Stats counts deliveries created at or after since and reads the queue.
func (r *Repository) Stats(_ context.Context, since, now time.Time) (notifier.Stats, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	stats := notifier.Stats{
		ByStatus:         make(map[notifier.Status]int),
		ByChannel:        make(map[notifier.Channel]int),
		FailuresByReason: make(map[string]int),
	}
	byDay := make(map[string]*notifier.DayCount)

	for _, delivery := range r.byID {
		if delivery.CreatedAt.Before(since) {
			continue
		}
		stats.Total++
		stats.ByStatus[delivery.Status]++
		stats.ByChannel[delivery.Channel]++
		if delivery.Status == notifier.StatusFailed {
			stats.FailuresByReason[delivery.FailureReason]++
		}

		key := delivery.CreatedAt.UTC().Format("2006-01-02")
		entry := byDay[key]
		if entry == nil {
			entry = &notifier.DayCount{Day: key}
			byDay[key] = entry
		}
		switch delivery.Status {
		case notifier.StatusSent:
			entry.Sent++
		case notifier.StatusFailed:
			entry.Failed++
		case notifier.StatusQueued:
			entry.Queued++
		}
	}
	stats.Daily = notifier.DaySeries(byDay, since, now)

	for id, j := range r.jobs {
		if j.done {
			continue
		}
		stats.Queue.Pending++
		if j.attempts > 0 {
			stats.Queue.Retrying++
		}
		created := r.byID[id].CreatedAt
		if stats.Queue.Oldest.IsZero() || created.Before(stats.Queue.Oldest) {
			stats.Queue.Oldest = created
		}
	}

	return stats, nil
}

// Applications lists the applications that have recorded a delivery.
func (r *Repository) Applications(context.Context) ([]string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	seen := make(map[string]struct{})
	for _, delivery := range r.byID {
		seen[delivery.Application] = struct{}{}
	}
	apps := make([]string, 0, len(seen))
	for app := range seen {
		apps = append(apps, app)
	}
	slices.Sort(apps)

	return apps, nil
}
