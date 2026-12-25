package notifier

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"go.ralva.dev/lib/outbox"
)

const (
	// defaultMaxAttempts is how many sends are tried before a delivery fails.
	defaultMaxAttempts = 6
	// defaultBaseBackoff is the delay after the first failed attempt.
	defaultBaseBackoff = 30 * time.Second
	// defaultMaxBackoff caps the delay between attempts.
	defaultMaxBackoff = time.Hour
)

// WorkerConfig tunes a Worker. The zero value is usable.
type WorkerConfig struct {
	// Logger receives retry and failure logs. Nil means slog.Default().
	Logger *slog.Logger
	// Now supplies the clock; nil means time.Now.
	Now func() time.Time
	// MaxAttempts is the number of sends before a delivery is failed.
	MaxAttempts int
	// BaseBackoff is the delay after the first failure; it doubles each time.
	BaseBackoff time.Duration
	// MaxBackoff caps the delay.
	MaxBackoff time.Duration
	// Limits returns an application's rate limits; nil means no application has
	// any. The worker enforces them by deferring jobs.
	Limits func(application string) RateLimits
	// Suppressions, when set, skips email sends to suppressed addresses and
	// finishes the delivery permanently with ReasonSuppressed.
	Suppressions SuppressionChecker
	// Rand returns a uniform value in [0, 1); nil means math/rand/v2. It drives the
	// retry jitter, so a test can pin the delay.
	Rand func() float64
}

// Worker is the send logic: as a JobHandler it sends one claimed job through the
// channel ports and settles the delivery. Transient failures are retried with
// exponential backoff; permanent ones, and exhausted retries, fail the delivery;
// a job over its application's rate limit is deferred. Finding due jobs is a
// Dispatcher's concern (PollDispatcher, or the NATS adapter).
type Worker struct {
	outbox Outbox
	email  EmailSender
	push   PushSender
	// lastPass is the UTC unix-nano time of the dispatcher's last completed pass
	// (see Beat); 0 before the first.
	lastPass atomic.Int64
	// reserved counts the sends in flight per application and channel, so the
	// rate-limit check counts them too (see reserve).
	reserved map[reservationKey]int
	cfg      WorkerConfig
	// reserveMu serializes the usage read and the reservation of a limited send.
	reserveMu sync.Mutex
}

// reservationKey names the rate-limited stream a send counts against.
type reservationKey struct {
	application string
	channel     Channel
}

// NewWorker returns a worker over the outbox and channel senders.
func NewWorker(outbox Outbox, email EmailSender, push PushSender, cfg WorkerConfig) *Worker {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = defaultMaxAttempts
	}
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = defaultBaseBackoff
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = defaultMaxBackoff
	}

	if cfg.Rand == nil {
		cfg.Rand = rand.Float64
	}

	return &Worker{outbox: outbox, email: email, push: push, cfg: cfg, reserved: make(map[reservationKey]int)}
}

// Handle is the JobHandler: it settles one claimed job (see settle). It returns
// an error only when the outbox could not record the outcome.
func (w *Worker) Handle(ctx context.Context, job Job) error {
	return w.settle(ctx, job, w.cfg.Now())
}

// Beat records that a dispatcher just completed a pass (claiming, even if
// nothing was due). Dispatchers call it so LastPass tells the console the
// delivery path is alive.
func (w *Worker) Beat() {
	w.lastPass.Store(w.cfg.Now().UnixNano())
}

// LastPass is when a dispatcher last completed a pass (claiming, even if nothing
// was due); the zero time before the first. A stale value means dispatching is
// stuck or failing.
func (w *Worker) LastPass() time.Time {
	nanos := w.lastPass.Load()
	if nanos == 0 {
		return time.Time{}
	}

	return time.Unix(0, nanos).UTC()
}

// MaxAttempts is how many sends are tried before a delivery fails.
func (w *Worker) MaxAttempts() int {
	return w.cfg.MaxAttempts
}

// Schedule is the delay before each retry: entry i is the wait after failed
// attempt i+1, so it has MaxAttempts-1 entries.
func (w *Worker) Schedule() []time.Duration {
	out := make([]time.Duration, 0, max(w.cfg.MaxAttempts-1, 0))
	for attempt := 1; attempt < w.cfg.MaxAttempts; attempt++ {
		out = append(out, outbox.Delay(attempt, w.cfg.BaseBackoff, w.cfg.MaxBackoff))
	}

	return out
}

// settle sends one job and records the outcome, or defers the job when the
// application is over a rate limit.
func (w *Worker) settle(ctx context.Context, job Job, now time.Time) error {
	next, release, limited, err := w.reserve(ctx, job, now)
	if err != nil {
		return err
	}
	defer release()
	if limited {
		w.cfg.Logger.InfoContext(ctx, "delivery deferred by a rate limit",
			"delivery", job.Delivery.ID, "application", job.Delivery.Application,
			"channel", job.Delivery.Channel, "retry_at", next)

		return w.outbox.Defer(ctx, job.Delivery.ID, next)
	}

	attempts := job.Attempts + 1

	started := w.cfg.Now()
	if job.Payload.Channel == ChannelEmail && w.cfg.Suppressions != nil {
		if _, suppressed, checkErr := w.cfg.Suppressions.IsSuppressed(ctx, job.Delivery.Application, job.Payload.Recipient); checkErr != nil {
			return checkErr
		} else if suppressed {
			w.cfg.Logger.InfoContext(ctx, "email send skipped: recipient suppressed",
				"delivery", job.Delivery.ID, "application", job.Delivery.Application)

			return w.outbox.Finish(ctx, job.Delivery.ID, StatusFailed, attempts, Attempt{
				StartedAt: started, Took: w.cfg.Now().Sub(started), Reason: ReasonSuppressed,
			})
		}
	}
	sendErr := w.send(ctx, job)
	attempt := Attempt{StartedAt: started, Took: w.cfg.Now().Sub(started)}
	if sendErr == nil {
		return w.outbox.Finish(ctx, job.Delivery.ID, StatusSent, attempts, attempt)
	}

	exhausted := attempts >= w.cfg.MaxAttempts
	attempt.Reason = failureReason(sendErr, exhausted)
	if outbox.IsPermanent(sendErr) || exhausted {
		w.cfg.Logger.WarnContext(ctx, "delivery failed",
			"delivery", job.Delivery.ID, "application", job.Delivery.Application,
			"channel", job.Delivery.Channel, "attempts", attempts, "error", sendErr)

		return w.outbox.Finish(ctx, job.Delivery.ID, StatusFailed, attempts, attempt)
	}

	next = now.Add(outbox.Jitter(outbox.Delay(attempts, w.cfg.BaseBackoff, w.cfg.MaxBackoff), w.cfg.Rand))
	w.cfg.Logger.InfoContext(ctx, "delivery will be retried",
		"delivery", job.Delivery.ID, "application", job.Delivery.Application,
		"channel", job.Delivery.Channel, "attempts", attempts, "retry_at", next)

	return w.outbox.Reschedule(ctx, job.Delivery.ID, attempts, next, attempt)
}

// rateWindow is one rate-limit window: its cap (0 means none), when it started
// and when the next one begins.
type rateWindow struct {
	since time.Time
	until time.Time
	limit int
}

// reserve decides whether the job may be sent now. When its application is over
// a rate limit it reports when the job may be sent (limited). Otherwise, if the
// application has a cap on the channel, it reserves a slot that counts against
// the cap until release is called (after the outcome is recorded), so concurrent
// sends of this process cannot all pass the check on the same stale usage: the
// overshoot within one process is zero. Replicas sharing the database do not see
// each other's reservations, so with several replicas the cap can be exceeded by
// at most (replicas - 1) x concurrency sends per window. release is always safe
// to call.
func (w *Worker) reserve(ctx context.Context, job Job, now time.Time) (next time.Time, release func(), limited bool, err error) {
	release = func() {}
	if w.cfg.Limits == nil {
		return time.Time{}, release, false, nil
	}
	application, channel := job.Delivery.Application, job.Delivery.Channel
	limits := w.cfg.Limits(application)
	perDay, perMinute := limits.PerDay(channel), limits.PerMinute(channel)
	if perDay <= 0 && perMinute <= 0 {
		return time.Time{}, release, false, nil
	}

	key := reservationKey{application: application, channel: channel}
	w.reserveMu.Lock()
	defer w.reserveMu.Unlock()
	inflight := w.reserved[key]

	for _, window := range []rateWindow{
		{limit: perDay, since: dayStart(now), until: dayStart(now).AddDate(0, 0, 1)},
		{limit: perMinute, since: minuteStart(now), until: minuteStart(now).Add(time.Minute)},
	} {
		if window.limit <= 0 {
			continue
		}
		used, usedErr := w.outbox.SentSince(ctx, application, channel, window.since)
		if usedErr != nil {
			return time.Time{}, release, false, usedErr
		}
		if used+inflight >= window.limit {
			return window.until, release, true, nil
		}
	}

	w.reserved[key]++

	return time.Time{}, func() {
		w.reserveMu.Lock()
		defer w.reserveMu.Unlock()
		if w.reserved[key]--; w.reserved[key] <= 0 {
			delete(w.reserved, key)
		}
	}, false, nil
}

// send dispatches the job's payload to its channel.
func (w *Worker) send(ctx context.Context, job Job) error {
	p := job.Payload

	switch p.Channel {
	case ChannelEmail:
		return w.email.SendEmail(ctx, job.Delivery.Application, EmailMessage{
			DeliveryID: job.Delivery.ID, Recipient: p.Recipient, Subject: p.Subject, Body: p.Body,
		})
	case ChannelPush:
		return w.push.SendPush(ctx, job.Delivery.Application, PushMessage{
			DeliveryID: job.Delivery.ID, Recipient: p.Recipient, Title: p.Title, Body: p.Body,
			URL: p.URL, P256dh: p.P256dh, Auth: p.Auth,
		})
	default:
		return Permanent(ErrNoSender)
	}
}
