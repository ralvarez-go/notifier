package memory

import (
	"context"
	"slices"
	"time"

	"go.ralvarez.dev/notifier"
)

// The Repository is also the event outbox the relay reads.
var _ notifier.EventOutbox = (*Repository)(nil)

// eventRow is an outcome event and its publication state.
type eventRow struct {
	nextAt        time.Time
	published     time.Time
	failedAt      time.Time
	failureReason string
	event         notifier.OutcomeEvent
}

// WithEvents makes the repository record an outcome event with every state
// change it describes, as the Postgres store does. Without it no event is kept.
func (r *Repository) WithEvents() *Repository {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.recordEvents = true

	return r
}

// ref identifies a delivery for the events written about it.
func ref(delivery notifier.Delivery) notifier.DeliveryRef {
	return notifier.DeliveryRef{
		ID: delivery.ID, Application: delivery.Application,
		Channel: delivery.Channel, IdempotencyKey: delivery.IdempotencyKey,
	}
}

// recordFinish writes the events a finished delivery announces: sent, or failed
// and dead-lettered together. The caller holds the lock.
func (r *Repository) recordFinish(
	delivery notifier.Delivery, status notifier.Status, attempts int, attempt notifier.Attempt,
) error {
	if !r.recordEvents {
		return nil
	}
	kinds := []notifier.EventKind{notifier.EventSent}
	if status == notifier.StatusFailed {
		kinds = []notifier.EventKind{notifier.EventFailed, notifier.EventDeadLettered}
	}
	now := time.Now()
	for _, kind := range kinds {
		event, err := notifier.NewOutcomeEvent(kind, ref(delivery), now)
		if err != nil {
			return err
		}
		event.Attempts = attempts
		event.Reason = attempt.Reason
		r.events = append(r.events, &eventRow{event: event, nextAt: now})
	}

	return nil
}

// recordRetry writes the retried event. The caller holds the lock.
func (r *Repository) recordRetry(delivery notifier.Delivery, operator string, now time.Time) error {
	if !r.recordEvents {
		return nil
	}
	event, err := notifier.NewOutcomeEvent(notifier.EventRetried, ref(delivery), now)
	if err != nil {
		return err
	}
	event.OperatorID = operator
	r.events = append(r.events, &eventRow{event: event, nextAt: now})

	return nil
}

// ClaimEvents leases up to limit due events, oldest first, skipping any whose
// delivery still has an earlier unpublished event.
func (r *Repository) ClaimEvents(
	_ context.Context, now time.Time, limit int, lease time.Duration,
) ([]notifier.OutcomeEvent, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	order := make([]*eventRow, 0, len(r.events))
	for _, row := range r.events {
		if row.published.IsZero() {
			order = append(order, row)
		}
	}
	slices.SortStableFunc(order, func(a, b *eventRow) int {
		if c := a.event.OccurredAt.Compare(b.event.OccurredAt); c != 0 {
			return c
		}

		return compareStrings(a.event.ID, b.event.ID)
	})

	blocked := make(map[string]bool)
	claimed := make([]notifier.OutcomeEvent, 0, limit)
	for _, row := range order {
		aggregate := row.event.AggregateID
		due := row.failedAt.IsZero() && !row.nextAt.After(now)
		if due && !blocked[aggregate] && len(claimed) < limit {
			row.nextAt = now.Add(lease)
			claimed = append(claimed, row.event)
		}
		// Whatever sits ahead of a delivery's later events holds them back.
		blocked[aggregate] = true
	}

	return claimed, nil
}

// compareStrings orders two strings, for a stable event order.
func compareStrings(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

// MarkEventPublished records that the broker accepted the event.
func (r *Repository) MarkEventPublished(_ context.Context, id string, now time.Time) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, row := range r.events {
		if row.event.ID == id && row.published.IsZero() {
			row.published = now.UTC()
		}
	}

	return nil
}

// RescheduleEvent leaves a failed publish for another try at next.
func (r *Repository) RescheduleEvent(_ context.Context, id string, next time.Time) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, row := range r.events {
		if row.event.ID == id && row.published.IsZero() {
			row.event.Tries++
			row.nextAt = next
		}
	}

	return nil
}

// ParkEvent marks an event the sink can never publish.
func (r *Repository) ParkEvent(_ context.Context, id string, at time.Time, reason string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, row := range r.events {
		if row.event.ID == id && row.published.IsZero() && row.failedAt.IsZero() {
			row.failedAt = at.UTC()
			row.failureReason = reason
			row.event.Tries++
			row.nextAt = at
		}
	}

	return nil
}

// FailedEvents returns the parked events, oldest failure first.
func (r *Repository) FailedEvents(_ context.Context, limit int) ([]notifier.FailedEvent, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	failed := make([]*eventRow, 0)
	for _, row := range r.events {
		if !row.published.IsZero() || row.failedAt.IsZero() {
			continue
		}
		failed = append(failed, row)
	}
	slices.SortStableFunc(failed, func(a, b *eventRow) int {
		if c := a.failedAt.Compare(b.failedAt); c != 0 {
			return c
		}

		return compareStrings(a.event.ID, b.event.ID)
	})

	events := make([]notifier.FailedEvent, 0, min(len(failed), max(limit, 0)))
	for _, row := range failed {
		if len(events) >= limit {
			break
		}
		events = append(events, notifier.FailedEvent{
			FailedAt:      row.failedAt,
			OccurredAt:    row.event.OccurredAt,
			ID:            row.event.ID,
			Kind:          row.event.Kind,
			AggregateID:   row.event.AggregateID,
			Application:   row.event.Application,
			Channel:       row.event.Channel,
			FailureReason: row.failureReason,
			Tries:         row.event.Tries,
		})
	}

	return events, nil
}

// RetryFailedEvent clears an event's failed state and makes it due now.
func (r *Repository) RetryFailedEvent(_ context.Context, id string, now time.Time) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	for _, row := range r.events {
		if row.event.ID == id && row.published.IsZero() && !row.failedAt.IsZero() {
			row.failedAt = time.Time{}
			row.failureReason = ""
			row.event.Tries = 0
			row.nextAt = now

			return true, nil
		}
	}

	return false, nil
}

// EventBacklog reports the unpublished events and the age of the oldest.
func (r *Repository) EventBacklog(_ context.Context) (notifier.EventBacklog, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	var backlog notifier.EventBacklog
	for _, row := range r.events {
		if !row.published.IsZero() {
			continue
		}
		if !row.failedAt.IsZero() {
			backlog.Failed++

			continue
		}
		backlog.Unpublished++
		if backlog.Oldest.IsZero() || row.event.OccurredAt.Before(backlog.Oldest) {
			backlog.Oldest = row.event.OccurredAt
		}
	}

	return backlog, nil
}

// PruneEvents deletes up to limit published events older than before.
func (r *Repository) PruneEvents(_ context.Context, before time.Time, limit int) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	kept := r.events[:0]
	removed := 0
	for _, row := range r.events {
		if !row.published.IsZero() && row.published.Before(before) && removed < limit {
			removed++

			continue
		}
		kept = append(kept, row)
	}
	r.events = kept

	return removed, nil
}
