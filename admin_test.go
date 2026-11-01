package notifier_test

import (
	"context"
	"testing"
	"time"

	"go.ralvarez.dev/notifier"
)

type fakeInspector struct {
	since time.Time
	now   time.Time
	size  int
}

func (f *fakeInspector) ListAll(_ context.Context, _ notifier.AdminFilter, page notifier.Page) (notifier.PageResult, error) {
	f.size = page.Size

	return notifier.PageResult{}, nil
}

func (f *fakeInspector) Stats(_ context.Context, since, now time.Time) (notifier.Stats, error) {
	f.since = since
	f.now = now

	return notifier.Stats{}, nil
}

func (f *fakeInspector) CountAll(context.Context, notifier.AdminFilter) (int, error) { return 0, nil }

func (f *fakeInspector) Applications(context.Context) ([]string, error) { return nil, nil }

func (f *fakeInspector) Outcomes(_ context.Context, from, to time.Time) (notifier.Outcomes, error) {
	f.since, f.now = from, to

	return notifier.Outcomes{}, nil
}

func TestAdminStatsWindowStartsAtMidnightOfTheFirstDay(t *testing.T) {
	fake := &fakeInspector{}
	admin := notifier.NewAdmin(fake, func() time.Time { return time.Date(2026, 10, 16, 15, 30, 0, 0, time.UTC) })

	if _, err := admin.Stats(t.Context(), 3); err != nil {
		t.Fatal(err)
	}

	if want := time.Date(2026, 10, 14, 0, 0, 0, 0, time.UTC); !fake.since.Equal(want) {
		t.Errorf("since = %v, want %v", fake.since, want)
	}
}

func TestAdminStatsDefaultsToAWeekAndRejectsOutOfRangeWindows(t *testing.T) {
	fake := &fakeInspector{}
	admin := notifier.NewAdmin(fake, func() time.Time { return time.Date(2026, 10, 16, 0, 0, 0, 0, time.UTC) })

	if _, err := admin.Stats(t.Context(), 0); err != nil {
		t.Fatal(err)
	}
	if want := time.Date(2026, 10, 10, 0, 0, 0, 0, time.UTC); !fake.since.Equal(want) {
		t.Errorf("default window since = %v, want %v", fake.since, want)
	}
	for _, days := range []int{-1, 91} {
		if _, err := admin.Stats(t.Context(), days); err == nil {
			t.Errorf("days=%d should be rejected", days)
		}
	}
}

func TestAdminListClampsThePageSize(t *testing.T) {
	fake := &fakeInspector{}
	admin := notifier.NewAdmin(fake, nil)

	_, _ = admin.ListDeliveries(t.Context(), notifier.AdminFilter{}, notifier.Page{})
	if fake.size != 50 {
		t.Errorf("default size = %d, want 50", fake.size)
	}
	_, _ = admin.ListDeliveries(t.Context(), notifier.AdminFilter{}, notifier.Page{Size: 100000})
	if fake.size > 200 {
		t.Errorf("size = %d, want it capped", fake.size)
	}
}

func TestAdminStatsHandsTheInjectedClockToTheInspector(t *testing.T) {
	fake := &fakeInspector{}
	clock := time.Date(2026, 10, 16, 15, 30, 0, 0, time.UTC)
	admin := notifier.NewAdmin(fake, func() time.Time { return clock })

	if _, err := admin.Stats(t.Context(), 3); err != nil {
		t.Fatal(err)
	}

	if !fake.now.Equal(clock) {
		t.Errorf("inspector saw now = %v, want the injected %v", fake.now, clock)
	}
}
