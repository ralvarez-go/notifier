package notifier_test

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"go.ralvarez.dev/notifier"
)

// detail reads a delivery's timeline through the memory store.
func (f *fixture) detail(t *testing.T, id string) notifier.DeliveryDetail {
	t.Helper()

	detail, err := f.repo.Detail(t.Context(), id)
	require.NoError(t, err)

	return detail
}

// limited returns a worker over the fixture's repository that enforces limits.
func (f *fixture) limited(limits map[string]notifier.RateLimits) *notifier.Worker {
	return notifier.NewWorker(f.repo, f.sender, f.sender, notifier.WorkerConfig{ //nolint:exhaustruct // defaults for the rest
		Now:         func() time.Time { return f.now },
		MaxAttempts: 3,
		BaseBackoff: time.Minute,
		Rand:        fullDelay,
		Limits:      func(application string) notifier.RateLimits { return limits[application] },
	})
}

func TestEveryAttemptLeavesATimelineRow(t *testing.T) {
	t.Parallel()

	f := newFixture(t, 3)
	delivery := f.send(t, "k1")

	f.sender.err = transientError{}
	_, err := f.runOnce(t, f.worker)
	require.NoError(t, err)
	f.now = f.now.Add(time.Minute)
	f.sender.err = nil
	_, err = f.runOnce(t, f.worker)
	require.NoError(t, err)

	detail := f.detail(t, delivery.ID)
	require.Len(t, detail.Attempts, 2)
	require.Equal(t, 1, detail.Attempts[0].No)
	require.Equal(t, notifier.OutcomeRescheduled, detail.Attempts[0].Outcome)
	require.Equal(t, "delivery_error", detail.Attempts[0].Reason)
	require.Equal(t, time.Date(2026, 10, 15, 12, 1, 0, 0, time.UTC), detail.Attempts[0].NextAttemptAt)
	require.Equal(t, 2, detail.Attempts[1].No)
	require.Equal(t, notifier.OutcomeSent, detail.Attempts[1].Outcome)
	require.Equal(t, 2, detail.Meta.AttemptsUsed)
}

func TestAFailedAttemptRecordsItsReasonNeverTheProviderError(t *testing.T) {
	t.Parallel()

	f := newFixture(t, 3)
	delivery := f.send(t, "k1")
	f.sender.err = notifier.Permanent(errors.New("550 mailbox secret@example.com does not exist"))

	_, err := f.runOnce(t, f.worker)
	require.NoError(t, err)

	detail := f.detail(t, delivery.ID)
	require.Len(t, detail.Attempts, 1)
	require.Equal(t, notifier.OutcomeFailed, detail.Attempts[0].Outcome)
	require.Equal(t, "rejected_by_channel", detail.Attempts[0].Reason)
}

func TestPausedApplicationsAreNotClaimedAndNothingIsDropped(t *testing.T) {
	t.Parallel()

	f := newFixture(t, 3)
	delivery := f.send(t, "k1")
	require.NoError(t, f.repo.SetPaused(t.Context(), "finance", true, "op", f.now))

	n, err := f.runOnce(t, f.worker)
	require.NoError(t, err)
	require.Zero(t, n)
	require.Empty(t, f.sender.email)
	require.Equal(t, notifier.StatusQueued, f.status(t, delivery.ID).Status, "the job is still pending")

	require.NoError(t, f.repo.SetPaused(t.Context(), "finance", false, "op", f.now))
	n, err = f.runOnce(t, f.worker)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, notifier.StatusSent, f.status(t, delivery.ID).Status)
}

func TestRetryOfADeadLetterResetsAttemptsAndIsSentAgain(t *testing.T) {
	t.Parallel()

	f := newFixture(t, 2)
	delivery := f.send(t, "k1")
	f.sender.err = notifier.Permanent(errors.New("rejected"))
	_, err := f.runOnce(t, f.worker)
	require.NoError(t, err)
	require.Equal(t, notifier.StatusFailed, f.status(t, delivery.ID).Status)

	result, err := f.repo.RetryDeadLetters(t.Context(), "op-1", []string{delivery.ID}, f.now)
	require.NoError(t, err)
	require.Equal(t, []string{delivery.ID}, result.Applied)

	f.sender.err = nil
	n, err := f.runOnce(t, f.worker)
	require.NoError(t, err)
	require.Equal(t, 1, n)

	detail := f.detail(t, delivery.ID)
	require.Equal(t, notifier.StatusSent, detail.Delivery.Status)
	require.Empty(t, detail.Delivery.FailureReason)
	require.Equal(t, 1, detail.Meta.AttemptsUsed, "the count started again from zero")
	require.Len(t, detail.Attempts, 3, "failed attempt, retry marker, sent attempt")
	require.Equal(t, notifier.ReasonOperatorRetry, detail.Attempts[1].Reason)
	require.Equal(t, 1, detail.Attempts[2].No)
}

func TestRateLimitDefersJobsToTheNextMinuteAndNeverDropsThem(t *testing.T) {
	t.Parallel()

	f := newFixture(t, 3)
	worker := f.limited(map[string]notifier.RateLimits{"finance": {EmailPerMinute: 1}})
	ids := []string{f.send(t, "k1").ID, f.send(t, "k2").ID, f.send(t, "k3").ID}

	n, err := f.runOnce(t, worker)
	require.NoError(t, err)
	require.Equal(t, 3, n)
	require.Len(t, f.sender.email, 1, "one send this minute")
	require.Equal(t, notifier.StatusSent, f.status(t, ids[0]).Status)

	for _, id := range ids[1:] {
		detail := f.detail(t, id)
		require.Equal(t, notifier.StatusQueued, detail.Delivery.Status, "deferred, not failed or dropped")
		require.Zero(t, detail.Meta.AttemptsUsed, "a deferral is not an attempt")
		require.Empty(t, detail.Attempts)
		require.Equal(t, time.Date(2026, 10, 15, 12, 1, 0, 0, time.UTC), detail.Meta.NextRetryAt)
	}

	n, err = f.runOnce(t, worker)
	require.NoError(t, err)
	require.Zero(t, n, "deferred jobs are not due again within the minute")

	f.now = f.now.Add(time.Minute)
	_, err = f.runOnce(t, worker)
	require.NoError(t, err)
	require.Len(t, f.sender.email, 2, "the next minute releases one more")

	f.now = f.now.Add(time.Minute)
	_, err = f.runOnce(t, worker)
	require.NoError(t, err)
	require.Len(t, f.sender.email, 3, "every job is eventually sent")
}

func TestDailyEmailCapDefersToTheNextUTCDay(t *testing.T) {
	t.Parallel()

	f := newFixture(t, 3)
	worker := f.limited(map[string]notifier.RateLimits{"finance": {EmailPerDay: 1}})
	first, second := f.send(t, "k1"), f.send(t, "k2")

	_, err := f.runOnce(t, worker)
	require.NoError(t, err)
	require.Equal(t, notifier.StatusSent, f.status(t, first.ID).Status)

	f.now = f.now.Add(10 * time.Hour)
	n, err := f.runOnce(t, worker)
	require.NoError(t, err)
	require.Zero(t, n, "still deferred later the same day")
	require.Equal(t, time.Date(2026, 10, 16, 0, 0, 0, 0, time.UTC), f.detail(t, second.ID).Meta.NextRetryAt)

	f.now = time.Date(2026, 10, 16, 0, 0, 0, 0, time.UTC)
	_, err = f.runOnce(t, worker)
	require.NoError(t, err)
	require.Equal(t, notifier.StatusSent, f.status(t, second.ID).Status)
}

func TestRateLimitsApplyPerApplication(t *testing.T) {
	t.Parallel()

	f := newFixture(t, 3)
	worker := f.limited(map[string]notifier.RateLimits{"finance": {EmailPerMinute: 1}})
	f.send(t, "k1")
	f.send(t, "k2")
	_, err := f.service.SendEmail(t.Context(), "gym", "g1", notifier.EmailMessage{Recipient: "a@example.com"})
	require.NoError(t, err)
	_, err = f.service.SendEmail(t.Context(), "gym", "g2", notifier.EmailMessage{Recipient: "a@example.com"})
	require.NoError(t, err)

	_, err = f.runOnce(t, worker)
	require.NoError(t, err)
	require.Len(t, f.sender.email, 3, "finance is capped at one, the unlimited gym sends both")
}

func TestWorkerReportsItsLastPassAndSchedule(t *testing.T) {
	t.Parallel()

	f := newFixture(t, 4)
	require.True(t, f.worker.LastPass().IsZero())

	_, err := f.runOnce(t, f.worker)
	require.NoError(t, err)
	require.Equal(t, f.now, f.worker.LastPass())

	require.Equal(t, 4, f.worker.MaxAttempts())
	require.Equal(t, []time.Duration{time.Minute, 2 * time.Minute, 4 * time.Minute}, f.worker.Schedule())
}
