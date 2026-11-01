package notifier

import (
	"context"
	"slices"
	"strings"
	"time"
)

// QueueOverview is the queue now: per application, plus the global view.
type QueueOverview struct {
	// Oldest is when the oldest pending job was recorded; zero when none.
	Oldest       time.Time
	Applications []ApplicationQueue
	// Schedule is the retry backoff after each failed attempt.
	Schedule         []time.Duration
	MaxAttempts      int
	Waiting          int
	Retrying         int
	ThroughputPerMin float64
	// PreviousThroughputPerMin is the throughput of the window before, for the delta.
	PreviousThroughputPerMin float64
	// AllPaused reports the global pause.
	AllPaused bool
}

// Queue reports every application's queue (configured applications with nothing
// pending included), the retry schedule and the throughput.
func (c *Console) Queue(ctx context.Context) (QueueOverview, error) {
	now := c.cfg.Now()

	snapshot, err := c.cfg.Store.QueueState(ctx, now.Add(-throughputWindow), now.Add(-2*throughputWindow))
	if err != nil {
		return QueueOverview{}, err
	}

	byName := make(map[string]ApplicationQueue, len(snapshot.Applications))
	for _, app := range snapshot.Applications {
		byName[app.Application] = app
	}
	for _, info := range c.cfg.Catalog.Applications() {
		if _, ok := byName[info.Name]; !ok {
			byName[info.Name] = ApplicationQueue{Application: info.Name}
		}
	}

	overview := QueueOverview{
		AllPaused:   snapshot.AllPaused,
		Schedule:    c.cfg.Worker.Schedule(),
		MaxAttempts: c.cfg.Worker.MaxAttempts(),
		Oldest:      oldestOf(snapshot.Applications),
	}
	for _, app := range byName {
		app.ThroughputPerMin = float64(app.SentInWindow) / throughputWindow.Minutes()
		app.PreviousThroughputPerMin = float64(app.PreviousSentInWindow) / throughputWindow.Minutes()
		overview.Waiting += app.Waiting
		overview.Retrying += app.Retrying
		overview.ThroughputPerMin += app.ThroughputPerMin
		overview.PreviousThroughputPerMin += app.PreviousThroughputPerMin
		overview.Applications = append(overview.Applications, app)
	}
	slices.SortFunc(overview.Applications, func(a, b ApplicationQueue) int {
		return strings.Compare(a.Application, b.Application)
	})

	return overview, nil
}

// PauseApplication stops the worker claiming the application's jobs. Nothing is
// dropped; they wait until it is resumed.
func (c *Console) PauseApplication(ctx context.Context, operator, application string) error {
	return c.setPaused(ctx, operator, application, true)
}

// ResumeApplication lets the worker claim the application's jobs again.
func (c *Console) ResumeApplication(ctx context.Context, operator, application string) error {
	return c.setPaused(ctx, operator, application, false)
}

// PauseAll stops the worker claiming any job.
func (c *Console) PauseAll(ctx context.Context, operator string) error {
	return c.setPaused(ctx, operator, AllApplications, true)
}

// ResumeAll clears the global pause and every application's pause.
func (c *Console) ResumeAll(ctx context.Context, operator string) error {
	if strings.TrimSpace(operator) == "" {
		return invalid("operator is required")
	}
	if err := c.cfg.Store.ResumeAll(ctx, operator, c.cfg.Now()); err != nil {
		return err
	}
	c.audit(ctx, "queue_resume_all", operator)

	return nil
}

// setPaused validates and applies one pause switch.
func (c *Console) setPaused(ctx context.Context, operator, application string, paused bool) error {
	if strings.TrimSpace(operator) == "" {
		return invalid("operator is required")
	}
	application = strings.TrimSpace(application)
	if application == "" || len(application) > maxApplicationName {
		return invalid("application is required")
	}

	if err := c.cfg.Store.SetPaused(ctx, application, paused, operator, c.cfg.Now()); err != nil {
		return err
	}
	c.audit(ctx, "queue_pause", operator, "application", application, "paused", paused)

	return nil
}
