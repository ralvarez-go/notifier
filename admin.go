package notifier

import (
	"context"
	"errors"
	"time"

	"go.ralva.dev/lib/errkind"
	"go.ralva.dev/lib/http/rest"
)

// DeliveryState is the lifecycle state the console shows for a delivery. It
// refines Status with what the outbox knows: whether a queued delivery has been
// tried, and whether a failed one is still waiting for an operator.
type DeliveryState string

const (
	// StateQueued is accepted and not yet attempted.
	StateQueued DeliveryState = "queued"
	// StateRetrying is waiting for another attempt after a failed one.
	StateRetrying DeliveryState = "retrying"
	// StateSent was accepted by the channel.
	StateSent DeliveryState = "sent"
	// StateFailed ended without being sent (it includes dead-lettered and discarded).
	StateFailed DeliveryState = "failed"
	// StateDeadLettered failed and has not been discarded: it waits for an operator.
	StateDeadLettered DeliveryState = "dead_lettered"
	// StateDiscarded failed and an operator discarded it.
	StateDiscarded DeliveryState = "discarded"
)

// Valid reports whether the state is one of the known values.
func (s DeliveryState) Valid() bool {
	switch s {
	case StateQueued, StateRetrying, StateSent, StateFailed, StateDeadLettered, StateDiscarded:
		return true
	default:
		return false
	}
}

// StateOf is the most specific state a delivery is in: a failed delivery is dead
// lettered until it is discarded; a queued one is retrying once it was attempted.
func StateOf(delivery Delivery) DeliveryState {
	switch {
	case delivery.Status == StatusSent:
		return StateSent
	case delivery.Status == StatusFailed && delivery.DiscardedAt.IsZero():
		return StateDeadLettered
	case delivery.Status == StatusFailed:
		return StateDiscarded
	case delivery.Attempts > 0:
		return StateRetrying
	default:
		return StateQueued
	}
}

// Has reports whether a delivery matches any of the states. A failed delivery
// matches both StateFailed and the more specific dead-lettered or discarded.
func Has(states []DeliveryState, delivery Delivery) bool {
	specific := StateOf(delivery)
	for _, state := range states {
		if state == specific || (state == StateFailed && delivery.Status == StatusFailed) {
			return true
		}
	}

	return false
}

// AdminFilter narrows an operator's cross-application listing. A zero field
// matches everything; Application empty means every application.
type AdminFilter struct {
	// From and To bound the time the delivery was created: From inclusive, To exclusive.
	From, To time.Time
	// States keeps deliveries in any of these states; empty means every state.
	States []DeliveryState
	// Application keeps only this application's deliveries.
	Application string
	// Search keeps only deliveries whose recipient, idempotency key or id contains
	// this text, ignoring case.
	Search string
	ListFilter
	// DeadLetter keeps only failed deliveries an operator has not discarded.
	DeadLetter bool
}

// QueueStats describes the delivery queue right now.
type QueueStats struct {
	// Oldest is when the oldest pending job was recorded; the zero time when the
	// queue is empty.
	Oldest time.Time
	// Pending is the number of jobs not yet finished.
	Pending int
	// Retrying is the pending jobs that have already been attempted at least once.
	Retrying int
}

// DayCount is one UTC day's deliveries by status.
type DayCount struct {
	// Day is the UTC day, formatted 2006-01-02.
	Day    string
	Sent   int
	Failed int
	Queued int
}

// Stats summarises deliveries since a point in time, plus the queue now.
type Stats struct {
	ByStatus         map[Status]int
	ByChannel        map[Channel]int
	FailuresByReason map[string]int
	Daily            []DayCount
	Queue            QueueStats
	Total            int
}

// Inspector is the read-only, cross-application view an operator needs. Unlike
// Repository it is not scoped to one application, so only the operator console
// may hold it.
type Inspector interface {
	// ListAll returns one page of deliveries across applications, newest first.
	// Each delivery carries its attempts and next attempt time.
	ListAll(ctx context.Context, filter AdminFilter, page Page) (PageResult, error)
	// CountAll counts the deliveries the filter matches, up to MaxCount.
	CountAll(ctx context.Context, filter AdminFilter) (int, error)
	// Stats counts deliveries created at or after since, and reads the queue. now
	// is the clock's reading, so the daily series ends on the caller's today.
	Stats(ctx context.Context, since, now time.Time) (Stats, error)
	// Applications lists the applications that have recorded a delivery.
	Applications(ctx context.Context) ([]string, error)
	// Outcomes counts what finished in [from, to), by when it finished: sends by the
	// time of the send, failures by the time of the last failed attempt.
	Outcomes(ctx context.Context, from, to time.Time) (Outcomes, error)
}

// Outcomes is what finished in a time window, counted when it finished (not when the
// delivery was created).
type Outcomes struct {
	// FailureReasons counts the failures by reason.
	FailureReasons map[string]int
	// Daily is one entry per UTC day, with the sends and failures that finished that day.
	Daily []DayCount
	// Applications counts the same sends and failures by application, so they add up to Sent
	// and Failed. An application with no outcome in the window is absent.
	Applications map[string]ApplicationOutcome
	Sent         int
	Failed       int
}

// ApplicationOutcome is what one application finished in a time window.
type ApplicationOutcome struct {
	Sent   int
	Failed int
}

// ErrInvalidDays reports a statistics window outside 1 to 90 days.
var ErrInvalidDays = errors.New("days must be between 1 and 90")

// MaxCount bounds CountAll, so a count over a huge table stays cheap; a result
// equal to it reads as "at least".
const MaxCount = 100000

const (
	maxStatsDays     = 90
	defaultStatsDays = 7
)

// Admin is the operator use cases over an Inspector.
type Admin struct {
	inspector Inspector
	now       func() time.Time
}

// NewAdmin returns the operator service. now is the clock; nil means time.Now.
func NewAdmin(inspector Inspector, now func() time.Time) *Admin {
	if now == nil {
		now = time.Now
	}

	return &Admin{inspector: inspector, now: now}
}

// ListDeliveries returns one page of deliveries across applications, applying
// the default and maximum page size.
func (a *Admin) ListDeliveries(ctx context.Context, filter AdminFilter, page Page) (PageResult, error) {
	return a.inspector.ListAll(ctx, filter, clampPage(page))
}

// clampPage applies the default and maximum page size.
func clampPage(page Page) Page {
	page.Size = rest.ClampPageSize(page.Size, defaultPageSize, maxPageSize)

	return page
}

// Stats summarises the last days days (7 by default, at most 90).
func (a *Admin) Stats(ctx context.Context, days int) (Stats, error) {
	switch {
	case days == 0:
		days = defaultStatsDays
	case days < 0 || days > maxStatsDays:
		return Stats{}, errkind.New(errkind.KindInvalid, ErrInvalidDays)
	}
	now := a.now()
	today := now.UTC().Truncate(24 * time.Hour)

	return a.inspector.Stats(ctx, today.AddDate(0, 0, -(days-1)), now)
}

// Outcomes counts what finished in the last span (1 hour to 90 days), and in the span
// before it, so a screen can show the change. Windows are true spans ending now, not
// whole UTC days.
func (a *Admin) Outcomes(ctx context.Context, span time.Duration) (current, previous Outcomes, err error) {
	if span < time.Hour || span > maxStatsDays*24*time.Hour {
		return Outcomes{}, Outcomes{}, errkind.New(errkind.KindInvalid, ErrInvalidDays)
	}
	now := a.now()

	current, err = a.inspector.Outcomes(ctx, now.Add(-span), now)
	if err != nil {
		return Outcomes{}, Outcomes{}, err
	}
	previous, err = a.inspector.Outcomes(ctx, now.Add(-2*span), now.Add(-span))
	if err != nil {
		return Outcomes{}, Outcomes{}, err
	}

	return current, previous, nil
}

// Applications lists the applications that have recorded a delivery.
func (a *Admin) Applications(ctx context.Context) ([]string, error) {
	return a.inspector.Applications(ctx)
}

// dayLayout is the key format DaySeries buckets a day by.
const dayLayout = "2006-01-02"

// DaySeries returns one DayCount per UTC day from since through now's day,
// taking counts from byDay (keyed 2006-01-02) and using zeros for the rest.
func DaySeries(byDay map[string]*DayCount, since, now time.Time) []DayCount {
	out := make([]DayCount, 0, 8) //nolint:mnd // a week by default
	last := now.UTC().Truncate(24 * time.Hour)
	for day := since.UTC().Truncate(24 * time.Hour); !day.After(last); day = day.AddDate(0, 0, 1) {
		key := day.Format(dayLayout)
		if entry, ok := byDay[key]; ok {
			out = append(out, *entry)

			continue
		}
		out = append(out, DayCount{Day: key})
	}

	return out
}
