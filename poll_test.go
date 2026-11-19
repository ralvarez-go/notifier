package notifier_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.ralva.dev/notifier"
	"go.ralva.dev/notifier/memory"
)

// fillTimeout bounds how long a test waits for the gate to fill. It is a
// failure ceiling, never an expected duration.
const fillTimeout = 5 * time.Second

// gateSender is a thread-safe sender whose email sends can be held open.
type gateSender struct {
	release chan struct{}
	running atomic.Int32
	peak    atomic.Int32
	emails  atomic.Int32
	pushes  atomic.Int32
}

func newGateSender() *gateSender {
	return &gateSender{release: make(chan struct{})}
}

func (s *gateSender) SendEmail(ctx context.Context, _ string, _ notifier.EmailMessage) error {
	now := s.running.Add(1)
	defer s.running.Add(-1)
	for {
		peak := s.peak.Load()
		if now <= peak || s.peak.CompareAndSwap(peak, now) {
			break
		}
	}

	select {
	case <-s.release:
	case <-ctx.Done():
		return ctx.Err()
	}
	s.emails.Add(1)

	return nil
}

func (s *gateSender) SendPush(_ context.Context, _ string, _ notifier.PushMessage) error {
	s.pushes.Add(1)

	return nil
}

// pollRig is a poller over an in-memory outbox with a gated sender.
type pollRig struct {
	repo    *memory.Repository
	service *notifier.Service
	sender  *gateSender
	worker  *notifier.Worker
}

func newPollRig() *pollRig {
	repo := memory.NewRepository()
	sender := newGateSender()

	return &pollRig{
		repo: repo, service: notifier.NewService(repo), sender: sender,
		worker: notifier.NewWorker(repo, sender, sender, notifier.WorkerConfig{}), //nolint:exhaustruct // defaults
	}
}

func (r *pollRig) queueEmails(t *testing.T, n int) {
	t.Helper()

	for i := range n {
		_, err := r.service.SendEmail(t.Context(), "finance", fmt.Sprintf("mail-%d", i), notifier.EmailMessage{Recipient: "a@example.com"})
		require.NoError(t, err)
	}
}

func (r *pollRig) queuePushes(t *testing.T, n int) {
	t.Helper()

	for i := range n {
		_, err := r.service.SendPush(t.Context(), "finance", fmt.Sprintf("push-%d", i), notifier.PushMessage{Recipient: "https://push.example/x"})
		require.NoError(t, err)
	}
}

func TestPollDispatcherBoundsConcurrencyPerChannel(t *testing.T) {
	t.Parallel()

	rig := newPollRig()
	rig.queueEmails(t, 9)
	poller := notifier.NewPollDispatcher(rig.repo, notifier.PollConfig{Concurrency: 3, Batch: 9}) //nolint:exhaustruct // defaults

	// Release only once the pool is actually full: waiting on the observable
	// condition keeps the test deterministic instead of racing a sleep.
	go func() {
		deadline := time.NewTimer(fillTimeout)
		defer deadline.Stop()
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		for rig.sender.running.Load() < 3 {
			select {
			case <-tick.C:
			case <-deadline.C:
				t.Errorf("sender never reached 3 concurrent sends")
				close(rig.sender.release)
				return
			}
		}
		close(rig.sender.release)
	}()
	n, err := poller.RunOnce(t.Context(), rig.worker.Handle)
	require.NoError(t, err)
	require.Equal(t, 9, n)
	require.EqualValues(t, 3, rig.sender.peak.Load(), "exactly the configured number of sends ran at once")
	require.EqualValues(t, 9, rig.sender.emails.Load())
}

func TestPollDispatcherSlowEmailDoesNotStallPush(t *testing.T) {
	t.Parallel()

	rig := newPollRig()
	rig.queueEmails(t, 2)
	rig.queuePushes(t, 3)
	poller := notifier.NewPollDispatcher(rig.repo, notifier.PollConfig{Concurrency: 1, Interval: 10 * time.Millisecond}) //nolint:exhaustruct // defaults

	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	wg.Go(func() { require.NoError(t, poller.Run(ctx, rig.worker.Handle)) })

	require.Eventually(t, func() bool { return rig.sender.pushes.Load() == 3 }, 5*time.Second, 10*time.Millisecond,
		"push is delivered while the email pool is stuck on a held send")
	require.Zero(t, rig.sender.emails.Load())

	close(rig.sender.release)
	require.Eventually(t, func() bool { return rig.sender.emails.Load() == 2 }, 5*time.Second, 10*time.Millisecond)
	cancel()
	wg.Wait()
}

func TestPollDispatcherBeatsEvenWhenIdle(t *testing.T) {
	t.Parallel()

	rig := newPollRig()
	poller := notifier.NewPollDispatcher(rig.repo, notifier.PollConfig{Beat: rig.worker.Beat}) //nolint:exhaustruct // defaults
	require.True(t, rig.worker.LastPass().IsZero())

	n, err := poller.RunOnce(t.Context(), rig.worker.Handle)
	require.NoError(t, err)
	require.Zero(t, n)
	require.False(t, rig.worker.LastPass().IsZero())
}

func TestPollDispatcherLetsAnInFlightSendFinishAtShutdown(t *testing.T) {
	t.Parallel()

	rig := newPollRig()
	rig.queueEmails(t, 1)
	poller := notifier.NewPollDispatcher(rig.repo, notifier.PollConfig{Concurrency: 1, Interval: 10 * time.Millisecond}) //nolint:exhaustruct // defaults

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		assert.NoError(t, poller.Run(ctx, rig.worker.Handle))
	}()

	require.Eventually(t, func() bool { return rig.sender.running.Load() == 1 }, 5*time.Second, 5*time.Millisecond,
		"the send is under way")
	cancel() // shutdown arrives while the send is held open

	select {
	case <-done:
		t.Fatal("Run returned while a send was still in flight")
	case <-time.After(100 * time.Millisecond):
	}

	close(rig.sender.release)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after the send finished")
	}
	require.EqualValues(t, 1, rig.sender.emails.Load(), "the send was not aborted by the shutdown")
}
