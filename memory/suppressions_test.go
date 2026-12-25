package memory_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.ralva.dev/notifier"
	"go.ralva.dev/notifier/memory"
)

type spyEmail struct{ called int }

func (s *spyEmail) SendEmail(context.Context, string, notifier.EmailMessage) error {
	s.called++
	return nil
}

func TestSuppressionsLifecycleAndWorkerSkip(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	now := time.Date(2026, 12, 25, 17, 0, 0, 0, time.UTC)

	sups := memory.NewSuppressions()

	// Transient bounce emits event but does NOT suppress.
	res, err := sups.RecordEmailFeedback(ctx, notifier.EmailFeedback{
		OccurredAt: now, Provider: "resend", ProviderEventID: "ev-1",
		Application: "finance", Recipient: "Soft@Example.com",
		Kind: notifier.EventEmailBounced, BounceType: notifier.BounceTypeTransient,
		Reason: notifier.SuppressionBouncedTransient,
	})
	require.NoError(t, err)
	assert.False(t, res.Suppressed)
	_, ok, err := sups.IsSuppressed(ctx, "finance", "soft@example.com")
	require.NoError(t, err)
	assert.False(t, ok)

	// Permanent bounce suppresses and emits event.
	res, err = sups.RecordEmailFeedback(ctx, notifier.EmailFeedback{
		OccurredAt: now, Provider: "resend", ProviderEventID: "ev-2",
		Application: "finance", Recipient: "Dead@Example.com",
		Kind: notifier.EventEmailBounced, BounceType: notifier.BounceTypePermanent,
		Reason: notifier.SuppressionBouncedPermanent,
	})
	require.NoError(t, err)
	assert.True(t, res.Suppressed)
	assert.NotEmpty(t, res.SuppressionID)

	// Duplicate provider event id is ignored.
	dup, err := sups.RecordEmailFeedback(ctx, notifier.EmailFeedback{
		OccurredAt: now, Provider: "resend", ProviderEventID: "ev-2",
		Application: "finance", Recipient: "Dead@Example.com",
		Kind: notifier.EventEmailBounced, BounceType: notifier.BounceTypePermanent,
	})
	require.NoError(t, err)
	assert.True(t, dup.Duplicate)
	assert.Len(t, sups.Events(), 2)

	// Worker skips SMTP for suppressed recipient and marks failed/suppressed.
	repo := memory.NewRepository()
	svc := notifier.NewService(repo)
	d, err := svc.SendEmail(ctx, "finance", "k-1", notifier.EmailMessage{
		Recipient: "dead@example.com", Subject: "hi", Body: "body",
	})
	require.NoError(t, err)

	jobs, err := repo.Claim(ctx, now, 10, time.Minute)
	require.NoError(t, err)
	require.Len(t, jobs, 1)

	spy := &spyEmail{}
	w := notifier.NewWorker(repo, spy, nil, notifier.WorkerConfig{
		Now: func() time.Time { return now }, Suppressions: sups,
	})
	require.NoError(t, w.Handle(ctx, jobs[0]))
	assert.Zero(t, spy.called, "SMTP must not be called for suppressed recipient")

	got, err := repo.Get(ctx, "finance", d.ID)
	require.NoError(t, err)
	assert.Equal(t, notifier.StatusFailed, got.Status)
	assert.Equal(t, notifier.ReasonSuppressed, got.FailureReason)

	// Unsuppress lifts the block.
	removed, err := sups.Unsuppress(ctx, res.SuppressionID, now.Add(time.Minute))
	require.NoError(t, err)
	assert.True(t, removed)
	_, ok, err = sups.IsSuppressed(ctx, "finance", "dead@example.com")
	require.NoError(t, err)
	assert.False(t, ok)
}
