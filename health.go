package notifier

import (
	"context"
	"time"
)

const (
	// probeTimeout bounds each dependency probe.
	probeTimeout = 5 * time.Second
	// defaultWorkerStaleAfter is how old the worker's last pass may be before the
	// worker check fails.
	defaultWorkerStaleAfter = time.Minute
	// defaultOldestWarn and defaultOldestFail are the oldest-job ages that warn
	// and fail the queue check.
	defaultOldestWarn = 5 * time.Minute
	defaultOldestFail = 30 * time.Minute
)

// HealthStatus is the verdict of one health check.
type HealthStatus string

const (
	// HealthOK means the dependency is fine.
	HealthOK HealthStatus = "ok"
	// HealthWarn means it works but needs attention.
	HealthWarn HealthStatus = "warn"
	// HealthFail means it is down or stuck.
	HealthFail HealthStatus = "fail"
)

// HealthCheck is one dependency's result.
type HealthCheck struct {
	Name   string
	Status HealthStatus
	Detail string
	Took   time.Duration
}

// HealthReport is every check plus the worst status among them.
type HealthReport struct {
	At     time.Time
	Status HealthStatus
	Checks []HealthCheck
}

// Probe checks one external dependency (the SMTP relay, the identity JWKS). The
// adapters in notifier/health implement it; tests inject fakes.
type Probe interface {
	// Name is the check's stable name, for example "smtp".
	Name() string
	// Check returns nil when the dependency is reachable. Its error must not carry
	// credentials.
	Check(ctx context.Context) error
}

// WorkerInfo is what the console reads from the running worker.
type WorkerInfo interface {
	// LastPass is when the worker last completed a pass; zero before the first.
	LastPass() time.Time
	// MaxAttempts is how many sends are tried before a delivery fails.
	MaxAttempts() int
	// Schedule is the delay before each retry.
	Schedule() []time.Duration
}

// worst returns the more severe of two statuses.
func worst(a, b HealthStatus) HealthStatus {
	if a == HealthFail || b == HealthFail {
		return HealthFail
	}
	if a == HealthWarn || b == HealthWarn {
		return HealthWarn
	}

	return HealthOK
}

// Health runs the checks: database, worker last pass, each probe, and the oldest
// pending job's age.
func (c *Console) Health(ctx context.Context) HealthReport {
	now := c.cfg.Now()
	checks := make([]HealthCheck, 0, 3+len(c.cfg.Probes))
	checks = append(checks, c.checkDatabase(ctx), c.checkWorker(now))
	for _, probe := range c.cfg.Probes {
		checks = append(checks, runProbe(ctx, probe))
	}
	checks = append(checks, c.checkOldest(ctx, now))

	status := HealthOK
	for _, check := range checks {
		status = worst(status, check.Status)
	}

	return HealthReport{At: now, Status: status, Checks: checks}
}

// checkDatabase pings the store.
func (c *Console) checkDatabase(ctx context.Context) HealthCheck {
	probeCtx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()

	started := time.Now()
	err := c.cfg.Store.Ping(probeCtx)
	check := HealthCheck{Name: "database", Status: HealthOK, Took: time.Since(started)}
	if err != nil {
		check.Status, check.Detail = HealthFail, "database is unreachable"
	}

	return check
}

// checkWorker fails when the worker's last pass is older than StaleAfter.
func (c *Console) checkWorker(now time.Time) HealthCheck {
	last := c.cfg.Worker.LastPass()
	check := HealthCheck{Name: "worker", Status: HealthOK}

	switch {
	case last.IsZero():
		check.Status, check.Detail = HealthWarn, "no pass has completed yet"
	case now.Sub(last) > c.cfg.StaleAfter:
		check.Status, check.Detail = HealthFail, "last pass was "+now.Sub(last).Truncate(time.Second).String()+" ago"
	default:
		check.Detail = "last pass " + now.Sub(last).Truncate(time.Second).String() + " ago"
	}

	return check
}

// runProbe runs one dependency probe under its timeout.
func runProbe(ctx context.Context, probe Probe) HealthCheck {
	probeCtx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()

	started := time.Now()
	err := probe.Check(probeCtx)
	check := HealthCheck{Name: probe.Name(), Status: HealthOK, Took: time.Since(started)}
	if err != nil {
		check.Status, check.Detail = HealthFail, err.Error()
	}

	return check
}

// checkOldest grades the age of the oldest pending job.
func (c *Console) checkOldest(ctx context.Context, now time.Time) HealthCheck {
	check := HealthCheck{Name: "oldest_job", Status: HealthOK}

	snapshot, err := c.cfg.Store.QueueState(ctx, now, now)
	if err != nil {
		check.Status, check.Detail = HealthFail, "queue is unreadable"

		return check
	}

	oldest := oldestOf(snapshot.Applications)
	if oldest.IsZero() {
		check.Detail = "queue is empty"

		return check
	}

	age := now.Sub(oldest).Truncate(time.Second)
	check.Detail = age.String()
	switch {
	case age >= c.cfg.OldestFail:
		check.Status = HealthFail
	case age >= c.cfg.OldestWarn:
		check.Status = HealthWarn
	}

	return check
}

// oldestOf is the earliest non-zero Oldest among the applications.
func oldestOf(apps []ApplicationQueue) time.Time {
	var oldest time.Time
	for _, app := range apps {
		if app.Oldest.IsZero() {
			continue
		}
		if oldest.IsZero() || app.Oldest.Before(oldest) {
			oldest = app.Oldest
		}
	}

	return oldest
}
