package postgres

import (
	"context"
	"fmt"
	"time"

	"go.ralva.dev/lib/conv"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"

	"go.ralva.dev/lib/db/postgres"

	"go.ralva.dev/notifier"
	"go.ralva.dev/notifier/postgres/db"
)

// The Store is also the event outbox the relay reads.
var _ notifier.EventOutbox = (*Store)(nil)

// WithEvents returns a Store that records an outcome event in the same
// transaction as every state change it describes. Without it no event row is
// ever written, so a deployment that does not publish events accumulates nothing.
func (s *Store) WithEvents() *Store {
	clone := *s
	clone.events = true

	return &clone
}

// recordFinish writes the events a finished delivery announces: sent, or failed
// and dead-lettered together. It runs inside the Finish transaction.
func (s *Store) recordFinish(
	ctx context.Context, q *db.Queries, id uuid.UUID, status notifier.Status, attempts int, attempt notifier.Attempt,
) error {
	if !s.events {
		return nil
	}
	row, err := q.DeliveryForEvent(ctx, postgres.UUIDOf(id))
	if err != nil {
		return err //nolint:wrapcheck // wrapped by the caller
	}
	ref := notifier.DeliveryRef{
		ID: id.String(), Application: row.Application,
		Channel: notifier.Channel(row.Channel), IdempotencyKey: row.IdempotencyKey,
	}

	kinds := []notifier.EventKind{notifier.EventSent}
	if status == notifier.StatusFailed {
		kinds = []notifier.EventKind{notifier.EventFailed, notifier.EventDeadLettered}
	}
	now := time.Now()
	for _, kind := range kinds {
		event, newErr := notifier.NewOutcomeEvent(kind, ref, now)
		if newErr != nil {
			return fmt.Errorf("new %s event: %w", kind, newErr)
		}
		event.Attempts = attempts
		event.Reason = attempt.Reason
		if insertErr := insertEvent(ctx, q, event); insertErr != nil {
			return insertErr
		}
	}

	return nil
}

// recordRetries writes a retried event for each delivery an operator put back in
// the queue. It runs inside the retry transaction.
func (s *Store) recordRetries(
	ctx context.Context, q *db.Queries, rows []db.RetryDeadLettersRow, operator string, now time.Time,
) error {
	if !s.events {
		return nil
	}
	for _, row := range rows {
		ref := notifier.DeliveryRef{
			ID: uuid.UUID(row.ID.Bytes).String(), Application: row.Application,
			Channel: notifier.Channel(row.Channel), IdempotencyKey: row.IdempotencyKey,
		}
		event, err := notifier.NewOutcomeEvent(notifier.EventRetried, ref, now)
		if err != nil {
			return fmt.Errorf("new retried event: %w", err)
		}
		event.OperatorID = operator
		if err = insertEvent(ctx, q, event); err != nil {
			return err
		}
	}

	return nil
}

// insertEvent stores one event row.
func insertEvent(ctx context.Context, q *db.Queries, event notifier.OutcomeEvent) error {
	id, err := uuid.Parse(event.ID)
	if err != nil {
		return fmt.Errorf("event id: %w", err)
	}
	aggregate, err := uuid.Parse(event.AggregateID)
	if err != nil {
		return fmt.Errorf("event aggregate id: %w", err)
	}

	return q.InsertEvent(ctx, db.InsertEventParams{ //nolint:wrapcheck // wrapped by the caller
		EventID:        postgres.UUIDOf(id),
		Kind:           string(event.Kind),
		AggregateID:    postgres.UUIDOf(aggregate),
		Application:    event.Application,
		Channel:        string(event.Channel),
		IdempotencyKey: event.IdempotencyKey,
		Attempts:       conv.SatInt32(event.Attempts),
		Reason:         event.Reason,
		OperatorID:     event.OperatorID,
		OccurredAt:     event.OccurredAt.UTC(),
	})
}

// ClaimEvents leases up to limit due events, oldest first, skipping any whose
// delivery still has an earlier unpublished event.
func (s *Store) ClaimEvents(
	ctx context.Context, now time.Time, limit int, lease time.Duration,
) ([]notifier.OutcomeEvent, error) {
	rows, err := s.q.ClaimEvents(ctx, db.ClaimEventsParams{
		Now: now, Batch: conv.SatInt32(limit), LeasedUntil: now.Add(lease),
	})
	if err != nil {
		return nil, postgres.MapErr(err, "claim events")
	}

	events := make([]notifier.OutcomeEvent, 0, len(rows))
	for _, row := range rows {
		events = append(events, notifier.OutcomeEvent{
			OccurredAt:     row.OccurredAt.UTC(),
			ID:             uuid.UUID(row.EventID.Bytes).String(),
			Kind:           notifier.EventKind(row.Kind),
			AggregateID:    uuid.UUID(row.AggregateID.Bytes).String(),
			Application:    row.Application,
			Channel:        notifier.Channel(row.Channel),
			IdempotencyKey: row.IdempotencyKey,
			Reason:         row.Reason,
			OperatorID:     row.OperatorID,
			Attempts:       int(row.Attempts),
			Tries:          int(row.PublishTries),
		})
	}

	return events, nil
}

// MarkEventPublished records that the broker accepted the event.
func (s *Store) MarkEventPublished(ctx context.Context, id string, now time.Time) error {
	parsed, err := uuid.Parse(id)
	if err != nil {
		return fmt.Errorf("postgres: event id: %w", err)
	}
	if _, err = s.q.MarkEventPublished(ctx, db.MarkEventPublishedParams{EventID: postgres.UUIDOf(parsed), At: pgtype.Timestamptz{Time: now.UTC(), Valid: true}}); err != nil {
		return postgres.MapErr(err, "mark event published")
	}

	return nil
}

// RescheduleEvent leaves a failed publish for another try at next.
func (s *Store) RescheduleEvent(ctx context.Context, id string, next time.Time) error {
	parsed, err := uuid.Parse(id)
	if err != nil {
		return fmt.Errorf("postgres: event id: %w", err)
	}
	if _, err = s.q.RescheduleEvent(ctx, db.RescheduleEventParams{EventID: postgres.UUIDOf(parsed), NextAttemptAt: next}); err != nil {
		return postgres.MapErr(err, "reschedule event")
	}

	return nil
}

// ParkEvent marks an event the sink can never publish.
func (s *Store) ParkEvent(ctx context.Context, id string, at time.Time, reason string) error {
	parsed, err := uuid.Parse(id)
	if err != nil {
		return fmt.Errorf("postgres: event id: %w", err)
	}
	if _, err = s.q.ParkEvent(ctx, db.ParkEventParams{
		EventID: postgres.UUIDOf(parsed), At: pgtype.Timestamptz{Time: at.UTC(), Valid: true}, Reason: reason,
	}); err != nil {
		return postgres.MapErr(err, "park event")
	}

	return nil
}

// FailedEvents returns the parked events, oldest failure first.
func (s *Store) FailedEvents(ctx context.Context, limit int) ([]notifier.FailedEvent, error) {
	rows, err := s.q.FailedEvents(ctx, conv.SatInt32(limit))
	if err != nil {
		return nil, postgres.MapErr(err, "failed events")
	}

	events := make([]notifier.FailedEvent, 0, len(rows))
	for _, row := range rows {
		events = append(events, notifier.FailedEvent{
			FailedAt:      row.FailedAt.Time.UTC(),
			OccurredAt:    row.OccurredAt.UTC(),
			ID:            uuid.UUID(row.EventID.Bytes).String(),
			Kind:          notifier.EventKind(row.Kind),
			AggregateID:   uuid.UUID(row.AggregateID.Bytes).String(),
			Application:   row.Application,
			Channel:       notifier.Channel(row.Channel),
			FailureReason: row.FailureReason,
			Tries:         int(row.PublishTries),
		})
	}

	return events, nil
}

// RetryFailedEvent clears an event's failed state and makes it due now.
func (s *Store) RetryFailedEvent(ctx context.Context, id string, now time.Time) (bool, error) {
	parsed, err := uuid.Parse(id)
	if err != nil {
		return false, fmt.Errorf("postgres: event id: %w", err)
	}
	changed, err := s.q.RetryFailedEvent(ctx, db.RetryFailedEventParams{
		EventID: postgres.UUIDOf(parsed), Next: now.UTC(),
	})
	if err != nil {
		return false, postgres.MapErr(err, "retry failed event")
	}

	return changed > 0, nil
}

// EventBacklog reports the unpublished events and the age of the oldest.
func (s *Store) EventBacklog(ctx context.Context) (notifier.EventBacklog, error) {
	row, err := s.q.EventBacklog(ctx)
	if err != nil {
		return notifier.EventBacklog{}, postgres.MapErr(err, "event backlog")
	}
	backlog := notifier.EventBacklog{Unpublished: int(row.Unpublished), Failed: int(row.Failed)}
	if row.Unpublished > 0 {
		backlog.Oldest = row.Oldest.UTC()
	}

	return backlog, nil
}

// PruneEvents deletes up to limit published events older than before.
func (s *Store) PruneEvents(ctx context.Context, before time.Time, limit int) (int, error) {
	removed, err := s.q.PruneEvents(ctx, db.PruneEventsParams{
		Before: pgtype.Timestamptz{Time: before.UTC(), Valid: true}, Batch: conv.SatInt32(limit),
	})
	if err != nil {
		return 0, postgres.MapErr(err, "prune events")
	}

	return int(removed), nil
}
