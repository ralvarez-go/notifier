package notifier

import "time"

// RateLimits caps what the worker sends for one application. A zero field is
// unlimited. The worker enforces them by deferring jobs to the next window; a
// deferred job is never dropped and never counts as an attempt.
type RateLimits struct {
	// EmailPerMinute caps emails per UTC minute.
	EmailPerMinute int
	// PushPerMinute caps push messages per UTC minute.
	PushPerMinute int
	// EmailPerDay caps emails per UTC day.
	EmailPerDay int
}

// PerMinute is the per-minute cap for the channel; 0 means unlimited.
func (l RateLimits) PerMinute(channel Channel) int {
	switch channel {
	case ChannelEmail:
		return l.EmailPerMinute
	case ChannelPush:
		return l.PushPerMinute
	default:
		return 0
	}
}

// PerDay is the per-day cap for the channel; 0 means unlimited. Only email has
// one.
func (l RateLimits) PerDay(channel Channel) int {
	if channel == ChannelEmail {
		return l.EmailPerDay
	}

	return 0
}

// LimitUsage is an application's limits next to what it has used in the current
// windows.
type LimitUsage struct {
	Limits RateLimits
	// EmailThisMinute, PushThisMinute and EmailToday are the sends accepted in the
	// current UTC minute and day.
	EmailThisMinute int
	PushThisMinute  int
	EmailToday      int
}

// minuteStart is the start of now's UTC minute.
func minuteStart(now time.Time) time.Time {
	return now.UTC().Truncate(time.Minute)
}

// dayStart is the start of now's UTC day.
func dayStart(now time.Time) time.Time {
	return now.UTC().Truncate(24 * time.Hour)
}
