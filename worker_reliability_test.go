package notifier_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"go.ralvarez.dev/notifier"
	"go.ralvarez.dev/notifier/memory"
)

// retryWorker is a worker over the fixture with the given jitter source and cap.
func (f *fixture) retryWorker(rnd func() float64, maxBackoff time.Duration) *notifier.Worker {
	return notifier.NewWorker(f.repo, f.sender, f.sender, notifier.WorkerConfig{ //nolint:exhaustruct // defaults for the rest
		Now:         func() time.Time { return f.now },
		MaxAttempts: 6,
		BaseBackoff: time.Minute,
		MaxBackoff:  maxBackoff,
		Rand:        rnd,
	})
}

func TestRetryJitterSpansTheUpperHalfOfTheBackoff(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		rnd  float64
		want time.Duration
	}{
		"lowest draw waits half the backoff":  {rnd: 0, want: 30 * time.Second},
		"middle draw waits three quarters":    {rnd: 0.5, want: 45 * time.Second},
		"highest draw waits the full backoff": {rnd: 0.999999999, want: time.Minute},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newFixture(t, 3)
			worker := f.retryWorker(func() float64 { return tc.rnd }, time.Hour)
			delivery := f.send(t, "k1")
			f.sender.err = transientError{}

			_, err := f.runOnce(t, worker)
			require.NoError(t, err)
			next := f.detail(t, delivery.ID).Meta.NextRetryAt
			require.WithinDuration(t, f.now.Add(tc.want), next, time.Millisecond)
		})
	}
}

func TestRetryJitterNeverExceedsTheCap(t *testing.T) {
	t.Parallel()

	f := newFixture(t, 3)
	// An out-of-range draw must still be clamped to the cap.
	worker := f.retryWorker(func() float64 { return 7 }, 10*time.Second)
	delivery := f.send(t, "k1")
	f.sender.err = transientError{}

	_, err := f.runOnce(t, worker)
	require.NoError(t, err)
	require.WithinDuration(t, f.now.Add(10*time.Second), f.detail(t, delivery.ID).Meta.NextRetryAt, time.Millisecond)
}

func TestRetryJitterDefaultSourceSpreadsRetries(t *testing.T) {
	t.Parallel()

	f := newFixture(t, 3)
	worker := f.retryWorker(nil, time.Hour)
	f.sender.err = transientError{}

	seen := map[time.Time]bool{}
	for i := range 20 {
		id := f.send(t, "key-"+string(rune('a'+i))).ID
		_, err := f.runOnce(t, worker)
		require.NoError(t, err)
		next := f.detail(t, id).Meta.NextRetryAt
		require.False(t, next.Before(f.now.Add(30*time.Second)), "never below half the backoff")
		require.False(t, next.After(f.now.Add(time.Minute)), "never above the backoff")
		seen[next] = true
		f.now = f.now.Add(time.Second) // keep the earlier retries from being due again
	}
	require.Greater(t, len(seen), 1, "retries are not all scheduled for the same instant")
}

// slowCountingSender counts concurrent-safe sends and holds each one briefly so
// the sends of a pass overlap.
type slowCountingSender struct {
	sent atomic.Int64
}

func (s *slowCountingSender) SendEmail(_ context.Context, _ string, _ notifier.EmailMessage) error {
	time.Sleep(20 * time.Millisecond)
	s.sent.Add(1)

	return nil
}

func (s *slowCountingSender) SendPush(_ context.Context, _ string, _ notifier.PushMessage) error {
	s.sent.Add(1)

	return nil
}

func TestRateLimitIsNotOvershotByConcurrentSends(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 10, 15, 12, 0, 0, 0, time.UTC)
	repo := memory.NewRepository()
	service := notifier.NewService(repo)
	sender := &slowCountingSender{}
	const limit = 3
	worker := notifier.NewWorker(repo, sender, sender, notifier.WorkerConfig{ //nolint:exhaustruct // defaults for the rest
		Now:  func() time.Time { return now },
		Rand: fullDelay,
		Limits: func(string) notifier.RateLimits {
			return notifier.RateLimits{EmailPerMinute: limit}
		},
	})
	for i := range 12 {
		_, err := service.SendEmail(t.Context(), "finance", "key-"+string(rune('a'+i)), notifier.EmailMessage{
			Recipient: "a@example.com", Subject: "hi", Body: "there",
		})
		require.NoError(t, err)
	}

	poller := notifier.NewPollDispatcher(repo, notifier.PollConfig{ //nolint:exhaustruct // defaults for the rest
		Now:         func() time.Time { return now },
		Batch:       12,
		Concurrency: 12,
	})
	handled, err := poller.RunOnce(t.Context(), worker.Handle)

	require.NoError(t, err)
	require.Equal(t, 12, handled)
	require.EqualValues(t, limit, sender.sent.Load(), "twelve concurrent sends against a cap of three send exactly three")
}
