package notifier_test

import (
	"errors"
	"testing"

	"go.ralvarez.dev/notifier"
)

func TestStatusAndChannelValidate(t *testing.T) {
	for _, s := range []notifier.Status{notifier.StatusQueued, notifier.StatusSent, notifier.StatusFailed} {
		if !s.Valid() {
			t.Errorf("status %q should be valid", s)
		}
	}
	for _, c := range []notifier.Channel{notifier.ChannelEmail, notifier.ChannelPush} {
		if !c.Valid() {
			t.Errorf("channel %q should be valid", c)
		}
	}
	if notifier.Status("done").Valid() || notifier.Status("").Valid() {
		t.Error("unknown status should be invalid")
	}
	if notifier.Channel("sms").Valid() || notifier.Channel("").Valid() {
		t.Error("unknown channel should be invalid")
	}
}

func TestStatsRejectsAnOutOfRangeWindowWithErrInvalidDays(t *testing.T) {
	admin := notifier.NewAdmin(&fakeInspector{}, nil)
	for _, days := range []int{-1, 91} {
		if _, err := admin.Stats(t.Context(), days); !errors.Is(err, notifier.ErrInvalidDays) {
			t.Errorf("days=%d error = %v, want ErrInvalidDays", days, err)
		}
	}
}
