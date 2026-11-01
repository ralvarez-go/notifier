package notifier

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
)

const (
	// defaultPollInterval is how often an idle channel loop looks for due jobs.
	defaultPollInterval = 5 * time.Second
	// defaultBatchSize is how many jobs one pass claims.
	defaultBatchSize = 20
	// defaultLease is how long a claimed job stays invisible to other workers; it
	// must exceed the longest single send.
	defaultLease = 2 * time.Minute
	// defaultConcurrency is how many jobs of one channel are handled at once.
	defaultConcurrency = 4
)

// pollChannels are the channels the poller drains, each with its own pool.
var pollChannels = []Channel{ChannelEmail, ChannelPush}

// PollConfig tunes a PollDispatcher. The zero value is usable.
type PollConfig struct {
	// Logger receives pass failures. Nil means slog.Default().
	Logger *slog.Logger
	// Now supplies the clock; nil means time.Now.
	Now func() time.Time
	// Beat, when set, is called after every completed pass (Worker.Beat), so the
	// console can tell dispatching is alive.
	Beat func()
	// Interval is how long an idle channel loop waits between passes.
	Interval time.Duration
	// Batch is the number of jobs one channel claims per pass.
	Batch int
	// Lease is how long a claimed job is hidden from other claimers.
	Lease time.Duration
	// Concurrency is how many jobs of one channel run at once; each channel has
	// its own pool, so a slow channel cannot stall the other.
	Concurrency int
}

// PollDispatcher is the default Dispatcher: it needs no infrastructure beyond
// the outbox. Each channel runs its own claim loop and worker pool.
type PollDispatcher struct {
	outbox Outbox
	cfg    PollConfig
}

// Dispatcher is what the poller implements.
var _ Dispatcher = (*PollDispatcher)(nil)

// NewPollDispatcher returns a poller over the outbox.
func NewPollDispatcher(outbox Outbox, cfg PollConfig) *PollDispatcher {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Beat == nil {
		cfg.Beat = func() {}
	}
	if cfg.Interval <= 0 {
		cfg.Interval = defaultPollInterval
	}
	if cfg.Batch <= 0 {
		cfg.Batch = defaultBatchSize
	}
	if cfg.Lease <= 0 {
		cfg.Lease = defaultLease
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = defaultConcurrency
	}

	return &PollDispatcher{outbox: outbox, cfg: cfg}
}

// Run drains every channel in its own loop until ctx is canceled, then waits for
// the in-flight handlers, which are not canceled with ctx.
func (d *PollDispatcher) Run(ctx context.Context, handle JobHandler) error {
	var wg sync.WaitGroup
	for _, channel := range pollChannels {
		wg.Go(func() { d.loop(ctx, channel, handle) })
	}
	wg.Wait()

	return nil
}

// RunOnce makes one pass over every channel and returns how many jobs it
// processed. It stops at the first pass that fails.
func (d *PollDispatcher) RunOnce(ctx context.Context, handle JobHandler) (int, error) {
	total := 0
	for _, channel := range pollChannels {
		n, err := d.pass(ctx, channel, handle)
		if err != nil {
			return total, err
		}
		total += n
	}

	return total, nil
}

// loop runs passes for one channel: straight away while batches come back full,
// otherwise after Interval.
func (d *PollDispatcher) loop(ctx context.Context, channel Channel, handle JobHandler) {
	ticker := time.NewTicker(d.cfg.Interval)
	defer ticker.Stop()

	for {
		n, err := d.pass(ctx, channel, handle)
		if err != nil && ctx.Err() == nil {
			d.cfg.Logger.ErrorContext(ctx, "outbox pass failed", "channel", channel, "error", err)
		}

		if err == nil && n >= d.cfg.Batch {
			if ctx.Err() != nil {
				return
			}

			continue
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// pass claims one batch of the channel's due jobs and runs them through the
// channel's pool. It returns how many it processed.
func (d *PollDispatcher) pass(ctx context.Context, channel Channel, handle JobHandler) (int, error) {
	jobs, err := d.outbox.ClaimToken(ctx, d.cfg.Now(), channel, d.cfg.Batch, d.cfg.Lease)
	if err != nil {
		return 0, err
	}

	// A send already under way must finish and record its outcome even once
	// shutdown has canceled ctx: a canceled context would abort the SMTP call
	// after the server accepted the message and leave the job unsettled, so it
	// would be sent again after the restart. Each handler bounds its own send.
	handlerCtx := context.WithoutCancel(ctx)

	var group errgroup.Group
	group.SetLimit(d.cfg.Concurrency)
	for _, job := range jobs {
		if ctx.Err() != nil {
			// Not started: the job keeps its lease and is claimed again later.
			break
		}
		group.Go(func() error { return handle(handlerCtx, job) })
	}
	if err := group.Wait(); err != nil {
		return 0, err //nolint:wrapcheck // the handler already names the failing operation
	}
	d.cfg.Beat()

	return len(jobs), nil
}
