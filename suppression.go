package notifier

import (
	"context"
	"strings"
	"time"
)

const (
	// EventEmailBounced announces a provider-reported email bounce (IDs & codes only).
	EventEmailBounced EventKind = "email_bounced"
	// EventEmailComplained announces a provider-reported spam complaint (IDs & codes only).
	EventEmailComplained EventKind = "email_complained"
	// EventSuppressed announces a send skipped because the recipient is suppressed.
	EventSuppressed EventKind = "suppressed"

	// ReasonSuppressed is the delivery failure_reason when a send is skipped by suppression.
	ReasonSuppressed = "suppressed"

	// SuppressionBouncedPermanent classifies a permanent mailbox bounce.
	SuppressionBouncedPermanent = "bounced_permanent"
	// SuppressionBouncedTransient classifies a temporary bounce (not suppressed).
	SuppressionBouncedTransient = "bounced_transient"
	// SuppressionComplained classifies a spam complaint.
	SuppressionComplained = "complained"

	// BounceTypePermanent indicates a hard/permanent bounce.
	BounceTypePermanent = "permanent"
	// BounceTypeTransient indicates a soft/transient bounce.
	BounceTypeTransient = "transient"
)

// Suppression is an active or removed email suppression record.
type Suppression struct {
	CreatedAt       time.Time
	RemovedAt       *time.Time
	ID              string
	Application     string
	Address         string
	Reason          string
	Source          string
	ProviderEventID string
	DeliveryID      string
}

// EmailFeedback is a normalized, verified bounce or complaint event from a provider webhook.
type EmailFeedback struct {
	OccurredAt      time.Time
	Provider        string
	ProviderEventID string
	Application     string
	Recipient       string
	Kind            EventKind
	BounceType      string
	Reason          string
	DeliveryID      string
}

// FeedbackResult summarizes recording one EmailFeedback event.
type FeedbackResult struct {
	SuppressionID string
	Duplicate     bool
	Suppressed    bool
}

// SuppressionChecker consults the suppression list before an email send.
type SuppressionChecker interface {
	IsSuppressed(ctx context.Context, application, address string) (Suppression, bool, error)
}

// SuppressionStore persists webhook dedupe rows, email suppressions, and outbox events.
type SuppressionStore interface {
	SuppressionChecker
	RecordEmailFeedback(ctx context.Context, fb EmailFeedback) (FeedbackResult, error)
	ListSuppressions(ctx context.Context, application string, limit int) ([]Suppression, error)
	Unsuppress(ctx context.Context, id string, at time.Time) (bool, error)
}

// NormalizeEmailAddress trims whitespace and lowercases an email address for matching.
func NormalizeEmailAddress(address string) string {
	return strings.ToLower(strings.TrimSpace(address))
}
