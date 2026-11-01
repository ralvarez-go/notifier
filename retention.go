package notifier

import (
	"context"
	"log/slog"
	"time"
)

const (
	// DefaultRetention is how long a finished delivery is kept. It is also how
	// long an idempotency key is remembered, so a caller that retries the same key
	// later than this sends again.
	DefaultRetention = 90 * 24 * time.Hour
	// defaultPruneBatch is how many deliveries one delete removes, so a large
	// backlog never holds a long transaction.
	defaultPruneBatch = 500
)

// RetentionConfig tunes a Retention. The zero value keeps DefaultRetention and
// prunes in batches of 500.
type RetentionConfig struct {
	// Logger receives the prune summary. Nil means slog.Default().
	Logger *slog.Logger
	// Now supplies the clock; nil means time.Now.
	Now func() time.Time
	// Window is how long a finished delivery is kept; zero means DefaultRetention.
	Window time.Duration
	// Batch is the most deliveries one delete removes; zero means 500.
	Batch int
}

// Retention deletes finished deliveries older than the window. A recipient is
// personal data, so it must not be kept forever.
type Retention struct {
	pruner Pruner
	cfg    RetentionConfig
}

// NewRetention returns a retention job over the pruner.
func NewRetention(pruner Pruner, cfg RetentionConfig) *Retention {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Window <= 0 {
		cfg.Window = DefaultRetention
	}
	if cfg.Batch <= 0 {
		cfg.Batch = defaultPruneBatch
	}

	return &Retention{pruner: pruner, cfg: cfg}
}

// Prune removes everything past the window, one batch at a time, and returns how
// many deliveries it deleted.
func (r *Retention) Prune(ctx context.Context) (int, error) {
	before := r.cfg.Now().Add(-r.cfg.Window)
	total := 0
	for {
		removed, err := r.pruner.PruneDeliveries(ctx, before, r.cfg.Batch)
		total += removed
		if err != nil {
			return total, err
		}
		if removed < r.cfg.Batch {
			return total, nil
		}
	}
}

// Run prunes every interval until ctx is canceled.
func (r *Retention) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		removed, err := r.Prune(ctx)
		switch {
		case err != nil:
			r.cfg.Logger.ErrorContext(ctx, "retention prune failed", "removed", removed, "error", err)
		case removed > 0:
			r.cfg.Logger.InfoContext(ctx, "retention pruned deliveries", "removed", removed)
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
