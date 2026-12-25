package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"go.ralva.dev/lib/db/postgres"
	"go.ralva.dev/notifier"
	"go.ralva.dev/notifier/postgres/db"
)

var _ notifier.SuppressionStore = (*Store)(nil)

// RecordEmailFeedback atomically dedupes the provider webhook event, records an
// active email suppression for permanent bounces or complaints, and appends a
// feedback OutcomeEvent when event recording is enabled.
func (s *Store) RecordEmailFeedback(ctx context.Context, fb notifier.EmailFeedback) (notifier.FeedbackResult, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return notifier.FeedbackResult{}, postgres.MapErr(err, "begin email feedback tx")
	}
	defer func() { _ = tx.Rollback(ctx) }()

	at := fb.OccurredAt.UTC()
	if at.IsZero() {
		at = time.Now().UTC()
	}

	if fb.ProviderEventID != "" {
		tag, execErr := tx.Exec(ctx,
			`INSERT INTO provider_webhook_events (provider, event_id, received_at) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`,
			fb.Provider, fb.ProviderEventID, at,
		)
		if execErr != nil {
			return notifier.FeedbackResult{}, postgres.MapErr(execErr, "record webhook event")
		}
		if tag.RowsAffected() == 0 {
			return notifier.FeedbackResult{Duplicate: true}, nil
		}
	}

	addr := notifier.NormalizeEmailAddress(fb.Recipient)
	shouldSuppress := fb.Kind == notifier.EventEmailComplained ||
		(fb.Kind == notifier.EventEmailBounced && fb.BounceType == notifier.BounceTypePermanent)

	var supID string
	if shouldSuppress {
		var existing uuid.UUID
		err = tx.QueryRow(ctx,
			`SELECT id FROM email_suppressions WHERE application = $1 AND address = $2 AND removed_at IS NULL`,
			fb.Application, addr,
		).Scan(&existing)
		switch {
		case err == nil:
			supID = existing.String()
		case errors.Is(err, pgx.ErrNoRows):
			id, idErr := uuid.NewV7()
			if idErr != nil {
				return notifier.FeedbackResult{}, fmt.Errorf("postgres: new suppression id: %w", idErr)
			}
			var deliveryArg any
			if fb.DeliveryID != "" {
				if parsed, parseErr := uuid.Parse(fb.DeliveryID); parseErr == nil {
					deliveryArg = parsed
				}
			}
			if _, execErr := tx.Exec(ctx,
				`INSERT INTO email_suppressions (id, application, address, reason, source, provider_event_id, delivery_id, created_at)
				 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
				id, fb.Application, addr, fb.Reason, fb.Provider, fb.ProviderEventID, deliveryArg, at,
			); execErr != nil {
				return notifier.FeedbackResult{}, postgres.MapErr(execErr, "insert email suppression")
			}
			supID = id.String()
		default:
			return notifier.FeedbackResult{}, postgres.MapErr(err, "lookup email suppression")
		}
	}

	if s.events {
		aggID := supID
		if aggID == "" {
			id, idErr := uuid.NewV7()
			if idErr != nil {
				return notifier.FeedbackResult{}, fmt.Errorf("postgres: new feedback aggregate id: %w", idErr)
			}
			aggID = id.String()
		}
		ev, evErr := notifier.NewOutcomeEvent(fb.Kind, notifier.DeliveryRef{
			ID: aggID, Application: fb.Application, Channel: notifier.ChannelEmail, IdempotencyKey: fb.DeliveryID,
		}, at)
		if evErr != nil {
			return notifier.FeedbackResult{}, fmt.Errorf("postgres: new feedback event: %w", evErr)
		}
		ev.Reason = fb.Reason
		if insertErr := insertEvent(ctx, db.New(tx), ev); insertErr != nil {
			return notifier.FeedbackResult{}, postgres.MapErr(insertErr, "insert feedback event")
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return notifier.FeedbackResult{}, postgres.MapErr(err, "commit email feedback tx")
	}

	return notifier.FeedbackResult{SuppressionID: supID, Suppressed: shouldSuppress}, nil
}

// IsSuppressed checks for an active suppression matching (application, address).
func (s *Store) IsSuppressed(ctx context.Context, application, address string) (notifier.Suppression, bool, error) {
	addr := notifier.NormalizeEmailAddress(address)
	var (
		sup        notifier.Suppression
		id         uuid.UUID
		deliveryID *uuid.UUID
	)
	err := s.pool.QueryRow(ctx,
		`SELECT id, application, address, reason, source, provider_event_id, delivery_id, created_at
		 FROM email_suppressions
		 WHERE application = $1 AND address = $2 AND removed_at IS NULL`,
		application, addr,
	).Scan(&id, &sup.Application, &sup.Address, &sup.Reason, &sup.Source, &sup.ProviderEventID, &deliveryID, &sup.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return notifier.Suppression{}, false, nil
	}
	if err != nil {
		return notifier.Suppression{}, false, postgres.MapErr(err, "check email suppression")
	}
	sup.ID = id.String()
	if deliveryID != nil {
		sup.DeliveryID = deliveryID.String()
	}

	return sup, true, nil
}

// ListSuppressions returns active suppressions (filtered by application if non-empty).
func (s *Store) ListSuppressions(ctx context.Context, application string, limit int) ([]notifier.Suppression, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	var (
		rows pgx.Rows
		err  error
	)
	if application != "" {
		rows, err = s.pool.Query(ctx,
			`SELECT id, application, address, reason, source, provider_event_id, delivery_id, created_at
			 FROM email_suppressions WHERE removed_at IS NULL AND application = $1
			 ORDER BY created_at DESC LIMIT $2`,
			application, limit,
		)
	} else {
		rows, err = s.pool.Query(ctx,
			`SELECT id, application, address, reason, source, provider_event_id, delivery_id, created_at
			 FROM email_suppressions WHERE removed_at IS NULL
			 ORDER BY created_at DESC LIMIT $1`,
			limit,
		)
	}
	if err != nil {
		return nil, postgres.MapErr(err, "list email suppressions")
	}
	defer rows.Close()

	out := make([]notifier.Suppression, 0)
	for rows.Next() {
		var (
			sup        notifier.Suppression
			id         uuid.UUID
			deliveryID *uuid.UUID
		)
		if scanErr := rows.Scan(&id, &sup.Application, &sup.Address, &sup.Reason, &sup.Source, &sup.ProviderEventID, &deliveryID, &sup.CreatedAt); scanErr != nil {
			return nil, postgres.MapErr(scanErr, "scan email suppression")
		}
		sup.ID = id.String()
		if deliveryID != nil {
			sup.DeliveryID = deliveryID.String()
		}
		out = append(out, sup)
	}

	return out, postgres.MapErr(rows.Err(), "iterate email suppressions")
}

// Unsuppress soft-removes an active suppression by id.
func (s *Store) Unsuppress(ctx context.Context, id string, at time.Time) (bool, error) {
	parsed, err := uuid.Parse(id)
	if err != nil {
		return false, fmt.Errorf("postgres: suppression id: %w", err)
	}
	tag, err := s.pool.Exec(ctx,
		`UPDATE email_suppressions SET removed_at = $2 WHERE id = $1 AND removed_at IS NULL`,
		parsed, at.UTC(),
	)
	if err != nil {
		return false, postgres.MapErr(err, "unsuppress email")
	}

	return tag.RowsAffected() > 0, nil
}
