package notifier

import (
	"context"
	"slices"
	"strings"
	"time"
)

// FailureReason is one reason's share of a window's failures next to the
// previous window of the same length.
type FailureReason struct {
	Reason string
	Count  int
	// Share is Count over the window's total failures, 0 to 1.
	Share float64
	// Previous is the count in the window before; Delta is Count - Previous.
	Previous int
	Delta    int
}

// FailureAnalysis compares the failures of the last window with the window before.
type FailureAnalysis struct {
	From          time.Time
	To            time.Time
	Reasons       []FailureReason
	Window        time.Duration
	Total         int
	PreviousTotal int
}

// Failures counts the failed deliveries created in the last window by reason,
// with each reason's share and its change against the window before. A reason
// seen only in the previous window is listed with a count of 0. application empty
// means every application.
func (c *Console) Failures(ctx context.Context, application string, window time.Duration) (FailureAnalysis, error) {
	if window < minFailureWindow || window > maxFailureWindow {
		return FailureAnalysis{}, invalid("window must be between 1 minute and 90 days")
	}
	to := c.cfg.Now()
	from := to.Add(-window)

	current, err := c.cfg.Store.FailureReasons(ctx, application, from, to)
	if err != nil {
		return FailureAnalysis{}, err
	}
	previous, err := c.cfg.Store.FailureReasons(ctx, application, from.Add(-window), from)
	if err != nil {
		return FailureAnalysis{}, err
	}

	analysis := FailureAnalysis{From: from, To: to, Window: window}
	for _, n := range current {
		analysis.Total += n
	}
	for _, n := range previous {
		analysis.PreviousTotal += n
	}

	reasons := make(map[string]struct{}, len(current)+len(previous))
	for reason := range current {
		reasons[reason] = struct{}{}
	}
	for reason := range previous {
		reasons[reason] = struct{}{}
	}
	for reason := range reasons {
		entry := FailureReason{
			Reason: reason, Count: current[reason], Previous: previous[reason],
			Delta: current[reason] - previous[reason],
		}
		if analysis.Total > 0 {
			entry.Share = float64(entry.Count) / float64(analysis.Total)
		}
		analysis.Reasons = append(analysis.Reasons, entry)
	}
	slices.SortFunc(analysis.Reasons, func(a, b FailureReason) int {
		if a.Count != b.Count {
			return b.Count - a.Count
		}

		return strings.Compare(a.Reason, b.Reason)
	})

	return analysis, nil
}
