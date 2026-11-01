package notifier_test

import (
	"context"
	"testing"
	"time"

	"go.ralvarez.dev/notifier"
)

type fakePruner struct {
	before  time.Time
	batches []int
	calls   int
}

func (f *fakePruner) PruneDeliveries(_ context.Context, before time.Time, _ int) (int, error) {
	f.before = before
	n := f.batches[f.calls]
	f.calls++

	return n, nil
}

func TestRetentionPrunesEverythingPastTheWindowInBatches(t *testing.T) {
	now := time.Date(2026, 10, 16, 12, 0, 0, 0, time.UTC)
	fake := &fakePruner{batches: []int{2, 2, 1}}
	job := notifier.NewRetention(fake, notifier.RetentionConfig{
		Now: func() time.Time { return now }, Window: 24 * time.Hour, Batch: 2,
	})

	removed, err := job.Prune(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	if removed != 5 || fake.calls != 3 {
		t.Errorf("removed %d in %d calls, want 5 in 3 (stop on the first short batch)", removed, fake.calls)
	}
	if want := now.Add(-24 * time.Hour); !fake.before.Equal(want) {
		t.Errorf("cutoff = %v, want %v", fake.before, want)
	}
}

func TestRetentionDefaultsToNinetyDays(t *testing.T) {
	now := time.Date(2026, 10, 16, 12, 0, 0, 0, time.UTC)
	fake := &fakePruner{batches: []int{0}}

	if _, err := notifier.NewRetention(fake, notifier.RetentionConfig{Now: func() time.Time { return now }}).Prune(t.Context()); err != nil {
		t.Fatal(err)
	}

	if want := now.Add(-90 * 24 * time.Hour); !fake.before.Equal(want) {
		t.Errorf("cutoff = %v, want %v", fake.before, want)
	}
}
