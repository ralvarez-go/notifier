package notifier_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"go.ralvarez.dev/notifier"
	"go.ralvarez.dev/notifier/memory"
)

// recordingSink remembers what it published and can be told to fail.
type recordingSink struct {
	failOn    map[string]bool
	poison    map[string]bool
	published []notifier.OutcomeEvent
}

func (s *recordingSink) Publish(_ context.Context, event notifier.OutcomeEvent) error {
	if s.poison[event.ID] || s.poison[event.AggregateID] {
		return notifier.Permanent(errors.New("event cannot be encoded"))
	}
	if s.failOn[event.ID] {
		return errors.New("broker unavailable")
	}
	s.published = append(s.published, event)

	return nil
}

// eventFixture is a memory repository that records events, with n finished
// deliveries behind it.
type eventFixture struct {
	repo *memory.Repository
	now  time.Time
}

func newEventFixture(t *testing.T) *eventFixture {
	t.Helper()

	return &eventFixture{
		repo: memory.NewRepository().WithEvents(),
		now:  time.Now().UTC().Add(time.Minute), // the memory store stamps events with the wall clock, so stay just ahead of it
	}
}

// finish accepts one email and finishes it with the status.
func (f *eventFixture) finish(t *testing.T, key string, status notifier.Status) string {
	t.Helper()
	delivery, err := f.repo.Enqueue(t.Context(), notifier.Delivery{ //nolint:exhaustruct // the store fills the rest
		ID: newID(t), Application: "finance", Channel: notifier.ChannelEmail, Recipient: "person@example.com",
		Status: notifier.StatusQueued, IdempotencyKey: key, CreatedAt: f.now,
	}, notifier.Payload{Channel: notifier.ChannelEmail, Recipient: "person@example.com"})
	require.NoError(t, err)
	require.NoError(t, f.repo.Finish(t.Context(), delivery.ID, status, 1, notifier.Attempt{StartedAt: f.now, Reason: reasonOf(status)}))

	return delivery.ID
}

func reasonOf(status notifier.Status) string {
	if status == notifier.StatusFailed {
		return "smtp_timeout"
	}

	return ""
}

func (f *eventFixture) relay(sink notifier.EventSink, cfg notifier.EventRelayConfig) *notifier.EventRelay {
	cfg.Now = func() time.Time { return f.now }
	if cfg.Lease == 0 {
		cfg.Lease = time.Millisecond
	}

	return notifier.NewEventRelay(f.repo, sink, cfg)
}

func TestRelayPublishesInOrderAndMarksEachPublished(t *testing.T) {
	t.Parallel()
	f := newEventFixture(t)
	first := f.finish(t, "k1", notifier.StatusSent)
	second := f.finish(t, "k2", notifier.StatusSent)
	sink := &recordingSink{}

	published, err := f.relay(sink, notifier.EventRelayConfig{}).Pass(t.Context())

	require.NoError(t, err)
	require.Equal(t, 2, published)
	require.Equal(t, []string{first, second}, []string{sink.published[0].AggregateID, sink.published[1].AggregateID})
	backlog, err := f.repo.EventBacklog(t.Context())
	require.NoError(t, err)
	require.Zero(t, backlog.Unpublished, "everything published is marked")
}

func TestRelayStopsAtAFailedPublishSoALaterEventNeverOvertakesIt(t *testing.T) {
	t.Parallel()
	f := newEventFixture(t)
	id := f.finish(t, "k1", notifier.StatusFailed) // failed, then dead_lettered, one delivery

	events, err := f.repo.ClaimEvents(t.Context(), f.now, 10, time.Millisecond)
	require.NoError(t, err)
	require.Len(t, events, 1, "only the earliest event of a delivery is claimable at a time")
	require.Equal(t, notifier.EventFailed, events[0].Kind)
	require.Equal(t, id, events[0].AggregateID)

	sink := &recordingSink{failOn: map[string]bool{events[0].ID: true}}
	f.now = f.now.Add(time.Minute) // the claim's lease has expired
	published, err := f.relay(sink, notifier.EventRelayConfig{}).Pass(t.Context())

	require.NoError(t, err)
	require.Zero(t, published)
	require.Empty(t, sink.published, "the dead-lettered event did not overtake the failed one")
}

func TestRelayRetriesAFailedPublishAfterABackoff(t *testing.T) {
	t.Parallel()
	f := newEventFixture(t)
	f.finish(t, "k1", notifier.StatusSent)
	sink := &recordingSink{failOn: map[string]bool{}}
	claim, err := f.repo.ClaimEvents(t.Context(), f.now, 1, time.Millisecond)
	require.NoError(t, err)
	require.Len(t, claim, 1)
	sink.failOn[claim[0].ID] = true
	f.now = f.now.Add(time.Minute)
	relay := f.relay(sink, notifier.EventRelayConfig{})

	_, err = relay.Pass(t.Context())
	require.NoError(t, err)
	require.Empty(t, sink.published)

	// Still backing off: nothing to claim yet.
	again, err := relay.Pass(t.Context())
	require.NoError(t, err)
	require.Zero(t, again)

	sink.failOn[claim[0].ID] = false
	f.now = f.now.Add(2 * time.Minute)
	published, err := relay.Pass(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, published)
}

func TestRelayReportsTheBacklogToItsMetricsHook(t *testing.T) {
	t.Parallel()
	f := newEventFixture(t)
	f.finish(t, "k1", notifier.StatusSent)
	var seen notifier.RelayPass
	relay := f.relay(&recordingSink{}, notifier.EventRelayConfig{OnPass: func(p notifier.RelayPass) { seen = p }})

	_, err := relay.Pass(t.Context())

	require.NoError(t, err)
	require.Equal(t, 1, seen.Published)
	require.Zero(t, seen.Backlog.Unpublished)
}

func TestRelayPrunesOnlyOldPublishedEvents(t *testing.T) {
	t.Parallel()
	f := newEventFixture(t)
	f.finish(t, "old", notifier.StatusSent)
	relay := f.relay(&recordingSink{}, notifier.EventRelayConfig{Retention: 24 * time.Hour})
	_, err := relay.Pass(t.Context())
	require.NoError(t, err)
	f.finish(t, "unpublished", notifier.StatusSent)

	f.now = f.now.Add(48 * time.Hour)
	removed, err := relay.Prune(t.Context())

	require.NoError(t, err)
	require.Equal(t, 1, removed, "the published event past the window goes")
	backlog, err := f.repo.EventBacklog(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, backlog.Unpublished, "an unpublished event is never purged")
}

func TestEventsAreNotRecordedUnlessEnabled(t *testing.T) {
	t.Parallel()
	repo := memory.NewRepository()
	delivery, err := repo.Enqueue(t.Context(), notifier.Delivery{ //nolint:exhaustruct // the store fills the rest
		ID: newID(t), Application: "finance", Channel: notifier.ChannelEmail, Recipient: "person@example.com",
		Status: notifier.StatusQueued, IdempotencyKey: "k", CreatedAt: time.Now(),
	}, notifier.Payload{Channel: notifier.ChannelEmail, Recipient: "person@example.com"})
	require.NoError(t, err)

	require.NoError(t, repo.Finish(t.Context(), delivery.ID, notifier.StatusSent, 1, notifier.Attempt{StartedAt: time.Now()}))

	backlog, err := repo.EventBacklog(t.Context())
	require.NoError(t, err)
	require.Zero(t, backlog.Unpublished)
}

func TestARepeatedFinishAnnouncesNothingTwice(t *testing.T) {
	t.Parallel()
	f := newEventFixture(t)
	id := f.finish(t, "k1", notifier.StatusSent)

	require.NoError(t, f.repo.Finish(t.Context(), id, notifier.StatusSent, 1, notifier.Attempt{StartedAt: f.now}))

	backlog, err := f.repo.EventBacklog(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, backlog.Unpublished)
}

// newID returns a fresh delivery id.
func newID(t *testing.T) string {
	t.Helper()
	id, err := uuid.NewV7()
	require.NoError(t, err)

	return id.String()
}

func TestAPermanentlyInvalidEventIsParkedAndNeverBlocksTheOthers(t *testing.T) {
	t.Parallel()
	f := newEventFixture(t)
	poisoned := f.finish(t, "bad", notifier.StatusSent)
	healthy := f.finish(t, "good", notifier.StatusSent)
	sink := &recordingSink{poison: map[string]bool{poisoned: true}}
	var seen notifier.RelayPass
	relay := f.relay(sink, notifier.EventRelayConfig{OnPass: func(p notifier.RelayPass) { seen = p }})

	published, err := relay.Pass(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, published, "the healthy event goes out in the same pass as the poisoned one")
	require.Equal(t, healthy, sink.published[0].AggregateID)
	require.Equal(t, 1, seen.Failed)
	require.Zero(t, seen.Parked, "the first tries use the normal backoff")

	f.now = f.now.Add(time.Minute)
	_, err = relay.Pass(t.Context())
	require.NoError(t, err)
	require.Zero(t, seen.Parked)

	f.now = f.now.Add(time.Minute)
	_, err = relay.Pass(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, seen.Parked, "after the third failed try the event is parked")
	require.Zero(t, seen.Backlog.Unpublished, "a parked event leaves the waiting backlog")
	require.Equal(t, 1, seen.Backlog.Failed, "and is counted as failed instead")

	failed, err := f.repo.FailedEvents(t.Context(), 10)
	require.NoError(t, err)
	require.Len(t, failed, 1)
	require.Equal(t, poisoned, failed[0].AggregateID)
	require.Equal(t, notifier.EventSent, failed[0].Kind)
	require.Equal(t, 3, failed[0].Tries)
	require.Contains(t, failed[0].FailureReason, "event cannot be encoded")

	f.now = f.now.Add(24 * time.Hour)
	_, err = relay.Pass(t.Context())
	require.NoError(t, err)
	require.Zero(t, seen.Failed, "a parked event is never retried on its own")
	require.True(t, seen.Backlog.Oldest.IsZero(), "it does not age the waiting backlog")

	delete(sink.poison, poisoned) // the fix is deployed
	retried, err := f.repo.RetryFailedEvent(t.Context(), failed[0].ID, f.now)
	require.NoError(t, err)
	require.True(t, retried)
	retried, err = f.repo.RetryFailedEvent(t.Context(), failed[0].ID, f.now)
	require.NoError(t, err)
	require.False(t, retried, "a repeat retry is a no-op")

	published, err = relay.Pass(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, published, "after the operator retries it, it goes out")
}

func TestRelayJittersARetryWithinTheUpperHalfOfTheBackoff(t *testing.T) {
	t.Parallel()
	f := newEventFixture(t)
	f.finish(t, "k1", notifier.StatusSent)
	sink := &recordingSink{failOn: map[string]bool{}}
	claim, err := f.repo.ClaimEvents(t.Context(), f.now, 1, time.Millisecond)
	require.NoError(t, err)
	require.Len(t, claim, 1)
	sink.failOn[claim[0].ID] = true
	f.now = f.now.Add(time.Minute)
	relay := f.relay(sink, notifier.EventRelayConfig{Rand: func() float64 { return 0 }})

	_, err = relay.Pass(t.Context())
	require.NoError(t, err)
	require.Empty(t, sink.published)

	f.now = f.now.Add(400 * time.Millisecond)
	early, err := relay.Pass(t.Context())
	require.NoError(t, err)
	require.Zero(t, early, "the fixed lower half of the backoff has not elapsed")

	f.now = f.now.Add(200 * time.Millisecond)
	delete(sink.failOn, claim[0].ID)
	published, err := relay.Pass(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, published, "with no jitter share the retry is due at half the backoff")
}
