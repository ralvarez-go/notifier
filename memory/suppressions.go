package memory

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"

	"go.ralva.dev/notifier"
)

// Suppressions is a thread-safe in-memory notifier.SuppressionStore for tests and dev.
type Suppressions struct {
	mu      sync.Mutex
	byID    map[string]notifier.Suppression
	seen    map[string]struct{}
	events  []notifier.OutcomeEvent
}

var _ notifier.SuppressionStore = (*Suppressions)(nil)

// NewSuppressions returns an empty in-memory suppression store.
func NewSuppressions() *Suppressions {
	return &Suppressions{
		byID: make(map[string]notifier.Suppression),
		seen: make(map[string]struct{}),
	}
}

// Events returns a copy of recorded feedback outcome events (for tests).
func (s *Suppressions) Events() []notifier.OutcomeEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]notifier.OutcomeEvent, len(s.events))
	copy(out, s.events)

	return out
}

// RecordEmailFeedback dedupes by (provider, event_id), suppresses permanent bounces
// and complaints, and records a feedback OutcomeEvent.
func (s *Suppressions) RecordEmailFeedback(_ context.Context, fb notifier.EmailFeedback) (notifier.FeedbackResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	key := fb.Provider + ":" + fb.ProviderEventID
	if fb.ProviderEventID != "" {
		if _, dup := s.seen[key]; dup {
			return notifier.FeedbackResult{Duplicate: true}, nil
		}
		s.seen[key] = struct{}{}
	}

	at := fb.OccurredAt.UTC()
	if at.IsZero() {
		at = time.Now().UTC()
	}
	addr := notifier.NormalizeEmailAddress(fb.Recipient)
	shouldSuppress := fb.Kind == notifier.EventEmailComplained ||
		(fb.Kind == notifier.EventEmailBounced && fb.BounceType == notifier.BounceTypePermanent)

	var supID string
	if shouldSuppress {
		for _, cur := range s.byID {
			if cur.RemovedAt == nil && cur.Application == fb.Application && cur.Address == addr {
				supID = cur.ID
				break
			}
		}
		if supID == "" {
			id, err := uuid.NewV7()
			if err != nil {
				return notifier.FeedbackResult{}, fmt.Errorf("memory: new suppression id: %w", err)
			}
			supID = id.String()
			s.byID[supID] = notifier.Suppression{
				ID:              supID,
				Application:     fb.Application,
				Address:         addr,
				Reason:          fb.Reason,
				Source:          fb.Provider,
				ProviderEventID: fb.ProviderEventID,
				DeliveryID:      fb.DeliveryID,
				CreatedAt:       at,
			}
		}
	}

	aggID := supID
	if aggID == "" {
		id, err := uuid.NewV7()
		if err != nil {
			return notifier.FeedbackResult{}, fmt.Errorf("memory: new event aggregate id: %w", err)
		}
		aggID = id.String()
	}
	ev, err := notifier.NewOutcomeEvent(fb.Kind, notifier.DeliveryRef{
		ID: aggID, Application: fb.Application, Channel: notifier.ChannelEmail, IdempotencyKey: fb.DeliveryID,
	}, at)
	if err != nil {
		return notifier.FeedbackResult{}, err
	}
	ev.Reason = fb.Reason
	s.events = append(s.events, ev)

	return notifier.FeedbackResult{SuppressionID: supID, Suppressed: shouldSuppress}, nil
}

// IsSuppressed reports whether an active suppression exists for (application, address).
func (s *Suppressions) IsSuppressed(_ context.Context, application, address string) (notifier.Suppression, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	addr := notifier.NormalizeEmailAddress(address)
	for _, cur := range s.byID {
		if cur.RemovedAt == nil && cur.Application == application && cur.Address == addr {
			return cur, true, nil
		}
	}

	return notifier.Suppression{}, false, nil
}

// ListSuppressions returns active suppressions (filtered by application if non-empty).
func (s *Suppressions) ListSuppressions(_ context.Context, application string, limit int) ([]notifier.Suppression, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if limit <= 0 {
		limit = 100
	}
	out := make([]notifier.Suppression, 0)
	for _, cur := range s.byID {
		if cur.RemovedAt != nil {
			continue
		}
		if application != "" && cur.Application != application {
			continue
		}
		out = append(out, cur)
		if len(out) >= limit {
			break
		}
	}

	return out, nil
}

// Unsuppress soft-removes an active suppression by id.
func (s *Suppressions) Unsuppress(_ context.Context, id string, at time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, ok := s.byID[id]
	if !ok || cur.RemovedAt != nil {
		return false, nil
	}
	t := at.UTC()
	cur.RemovedAt = &t
	s.byID[id] = cur

	return true, nil
}
