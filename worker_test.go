package notifier_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"go.ralvarez.dev/notifier"
	"go.ralvarez.dev/notifier/memory"
)

// recordingSender records every send and fails on demand.
type recordingSender struct {
	err   error
	email []notifier.EmailMessage
	push  []notifier.PushMessage
}

func (s *recordingSender) SendEmail(_ context.Context, _ string, m notifier.EmailMessage) error {
	s.email = append(s.email, m)

	return s.err
}

func (s *recordingSender) SendPush(_ context.Context, _ string, m notifier.PushMessage) error {
	s.push = append(s.push, m)

	return s.err
}

// fullDelay pins the retry jitter to its upper end, so a retry waits exactly the
// computed backoff and the schedule assertions stay exact.
func fullDelay() float64 { return 1 }

// transientError is a failure a retry can fix.
type transientError struct{}

func (transientError) Error() string { return "temporary" }

// fixture builds a service and worker over one in-memory repository and a
// controllable clock.
type fixture struct {
	repo    *memory.Repository
	sender  *recordingSender
	service *notifier.Service
	worker  *notifier.Worker
	now     time.Time
}

func newFixture(t *testing.T, maxAttempts int) *fixture {
	t.Helper()

	f := &fixture{
		repo:   memory.NewRepository(),
		sender: &recordingSender{},
		now:    time.Date(2026, 10, 15, 12, 0, 0, 0, time.UTC),
	}
	f.service = notifier.NewService(f.repo)
	f.worker = notifier.NewWorker(f.repo, f.sender, f.sender, notifier.WorkerConfig{ //nolint:exhaustruct // defaults for the rest
		Now:         func() time.Time { return f.now },
		MaxAttempts: maxAttempts,
		BaseBackoff: time.Minute,
		MaxBackoff:  10 * time.Minute,
		Rand:        fullDelay,
	})

	return f
}

// runOnce makes one polling pass that settles through w, one job at a time so
// the rate-limit checks stay deterministic.
func (f *fixture) runOnce(t *testing.T, w *notifier.Worker) (int, error) {
	t.Helper()

	poller := notifier.NewPollDispatcher(f.repo, notifier.PollConfig{ //nolint:exhaustruct // defaults for the rest
		Now:         func() time.Time { return f.now },
		Beat:        w.Beat,
		Concurrency: 1,
	})

	return poller.RunOnce(t.Context(), w.Handle)
}

func (f *fixture) send(t *testing.T, key string) notifier.Delivery {
	t.Helper()

	delivery, err := f.service.SendEmail(t.Context(), "finance", key, notifier.EmailMessage{
		Recipient: "a@example.com", Subject: "hi", Body: "there",
	})
	require.NoError(t, err)

	return delivery
}

func (f *fixture) status(t *testing.T, id string) notifier.Delivery {
	t.Helper()

	delivery, err := f.service.GetDelivery(t.Context(), "finance", id)
	require.NoError(t, err)

	return delivery
}

func TestSendIsQueuedAndDeliveredByTheWorker(t *testing.T) {
	t.Parallel()

	f := newFixture(t, 3)
	delivery := f.send(t, "k1")
	require.Equal(t, notifier.StatusQueued, delivery.Status, "the request path never sends")
	require.Empty(t, f.sender.email)

	n, err := f.runOnce(t, f.worker)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Len(t, f.sender.email, 1)
	require.Equal(t, notifier.StatusSent, f.status(t, delivery.ID).Status)

	n, err = f.runOnce(t, f.worker)
	require.NoError(t, err)
	require.Zero(t, n, "a settled job is not delivered twice")
}

func TestRepeatedKeyQueuesOnce(t *testing.T) {
	t.Parallel()

	f := newFixture(t, 3)
	first := f.send(t, "same")
	second := f.send(t, "same")
	require.Equal(t, first.ID, second.ID)

	_, err := f.runOnce(t, f.worker)
	require.NoError(t, err)
	require.Len(t, f.sender.email, 1)
}

func TestTransientFailureIsRetriedWithBackoffThenSent(t *testing.T) {
	t.Parallel()

	f := newFixture(t, 3)
	delivery := f.send(t, "k1")

	f.sender.err = transientError{}
	_, err := f.runOnce(t, f.worker)
	require.NoError(t, err)
	require.Equal(t, notifier.StatusQueued, f.status(t, delivery.ID).Status)

	// Not due yet: the first failure waits one BaseBackoff.
	n, err := f.runOnce(t, f.worker)
	require.NoError(t, err)
	require.Zero(t, n)

	f.now = f.now.Add(time.Minute)
	f.sender.err = nil
	n, err = f.runOnce(t, f.worker)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, notifier.StatusSent, f.status(t, delivery.ID).Status)
}

func TestRetriesExhaustedFailsTheDelivery(t *testing.T) {
	t.Parallel()

	f := newFixture(t, 2)
	delivery := f.send(t, "k1")
	f.sender.err = transientError{}

	for range 2 {
		_, err := f.runOnce(t, f.worker)
		require.NoError(t, err)
		f.now = f.now.Add(time.Hour)
	}

	got := f.status(t, delivery.ID)
	require.Equal(t, notifier.StatusFailed, got.Status)
	require.Equal(t, "retries_exhausted", got.FailureReason)
	require.Len(t, f.sender.email, 2)
}

func TestPermanentFailureIsNotRetried(t *testing.T) {
	t.Parallel()

	f := newFixture(t, 5)
	delivery := f.send(t, "k1")
	f.sender.err = notifier.Permanent(errors.New("mailbox does not exist"))

	_, err := f.runOnce(t, f.worker)
	require.NoError(t, err)

	got := f.status(t, delivery.ID)
	require.Equal(t, notifier.StatusFailed, got.Status)
	require.Equal(t, "rejected_by_channel", got.FailureReason)

	f.now = f.now.Add(24 * time.Hour)
	n, err := f.runOnce(t, f.worker)
	require.NoError(t, err)
	require.Zero(t, n)
	require.Len(t, f.sender.email, 1)
}

func TestMissingSenderFailsWithAReadableReason(t *testing.T) {
	t.Parallel()

	f := newFixture(t, 5)
	delivery := f.send(t, "k1")
	f.sender.err = notifier.Permanent(notifier.ErrNoSender)

	_, err := f.runOnce(t, f.worker)
	require.NoError(t, err)
	require.Equal(t, "no_sender_configured", f.status(t, delivery.ID).FailureReason)
}

func TestReadsAreScopedToTheApplication(t *testing.T) {
	t.Parallel()

	f := newFixture(t, 3)
	delivery := f.send(t, "k1")

	_, err := f.service.GetDelivery(t.Context(), "gym", delivery.ID)
	require.Error(t, err, "another application's delivery is not found")

	page, err := f.service.ListDeliveries(t.Context(), "gym", notifier.ListFilter{}, notifier.Page{})
	require.NoError(t, err)
	require.Empty(t, page.Deliveries)
}

func TestAGoneRecipientFailsWithItsOwnReasonAndIsListable(t *testing.T) {
	t.Parallel()

	f := newFixture(t, 5)
	delivery := f.send(t, "k1")
	f.send(t, "k2") // stays queued: a different outcome the filter must exclude
	f.sender.err = notifier.Gone(errors.New("410 gone"))

	_, err := f.runOnce(t, f.worker)
	require.NoError(t, err)

	require.Equal(t, "recipient_gone", f.status(t, delivery.ID).FailureReason)

	page, err := f.service.ListDeliveries(t.Context(), "finance",
		notifier.ListFilter{Status: notifier.StatusFailed, FailureReason: "recipient_gone"}, notifier.Page{})
	require.NoError(t, err)
	require.Len(t, page.Deliveries, 2, "both sends were attempted and both recipients are gone")
}
