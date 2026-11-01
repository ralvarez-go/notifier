package notifier

import (
	"context"
	"sync"
	"time"
)

// defaultHistoryCapacity is a day of one-minute samples.
const defaultHistoryCapacity = 24 * 60

type (
	// QueueApplicationSample is one application's queue depth at one moment.
	QueueApplicationSample struct {
		Waiting  int
		Retrying int
	}

	// QueueSample is the queue depth at one moment.
	QueueSample struct {
		At           time.Time
		Waiting      int
		Retrying     int
		Applications map[string]QueueApplicationSample
	}
)

// QueueHistory keeps the most recent queue-depth samples in memory. It is lost on
// restart, which is why the console labels the chart as since-start.
type QueueHistory struct {
	samples []QueueSample
	next    int
	size    int
	mu      sync.Mutex
}

// NewQueueHistory returns a history that keeps up to capacity samples; zero means
// a day of one-minute samples.
func NewQueueHistory(capacity int) *QueueHistory {
	if capacity <= 0 {
		capacity = defaultHistoryCapacity
	}

	return &QueueHistory{samples: make([]QueueSample, capacity)}
}

// Record adds a sample, dropping the oldest when full.
func (h *QueueHistory) Record(sample QueueSample) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.samples[h.next] = sample
	h.next = (h.next + 1) % len(h.samples)
	h.size = min(h.size+1, len(h.samples))
}

// Since returns the samples taken at or after since, oldest first.
func (h *QueueHistory) Since(since time.Time) []QueueSample {
	h.mu.Lock()
	defer h.mu.Unlock()

	out := make([]QueueSample, 0, h.size)
	start := (h.next - h.size + len(h.samples)) % len(h.samples)
	for i := range h.size {
		sample := h.samples[(start+i)%len(h.samples)]
		if !sample.At.Before(since) {
			out = append(out, sample)
		}
	}

	return out
}

// SampleQueue reads the queue depth and records it.
func (c *Console) SampleQueue(ctx context.Context) error {
	if c.cfg.History == nil {
		return nil
	}
	now := c.cfg.Now()

	snapshot, err := c.cfg.Store.QueueState(ctx, now, now)
	if err != nil {
		return err
	}

	sample := QueueSample{At: now, Applications: make(map[string]QueueApplicationSample)}
	for _, app := range snapshot.Applications {
		sample.Waiting += app.Waiting
		sample.Retrying += app.Retrying
		sample.Applications[app.Application] = QueueApplicationSample{Waiting: app.Waiting, Retrying: app.Retrying}
	}
	c.cfg.History.Record(sample)

	return nil
}

// RunSampler samples the queue depth every interval until ctx is canceled.
func (c *Console) RunSampler(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		if err := c.SampleQueue(ctx); err != nil && ctx.Err() == nil {
			c.cfg.Logger.WarnContext(ctx, "queue sample failed", "error", err)
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// QueueHistorySince returns the recorded queue depth since since, or nil when no
// history is kept.
func (c *Console) QueueHistorySince(since time.Time) []QueueSample {
	if c.cfg.History == nil {
		return nil
	}

	return c.cfg.History.Since(since)
}
