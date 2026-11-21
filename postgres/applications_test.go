package postgres_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"go.ralva.dev/notifier"
)

func seedApp() notifier.Application {
	return notifier.Application{
		Code: "repuestos", CreatedAt: time.Now().UTC().Truncate(time.Microsecond), CreatedBy: "apps file",
		Push: &notifier.PushSettings{
			Subscriber: "mailto:ops@repuestos.example", PublicKey: "pub", PrivateKeyFile: "/run/vapid/repuestos.key",
			AllowedHosts: []string{"push.example"},
		},
		Limits: &notifier.RateLimits{EmailPerMinute: 10, PushPerMinute: 20, EmailPerDay: 500},
	}
}

func TestSeedingRegistersTheApplicationWithItsPushAndLimits(t *testing.T) {
	t.Parallel()
	store := newStore(t)

	require.NoError(t, store.SeedApplication(t.Context(), seedApp()))

	apps, err := store.ListApplications(t.Context())
	require.NoError(t, err)
	require.Len(t, apps, 1)
	got := apps[0]
	require.Equal(t, "repuestos", got.Code)
	require.False(t, got.Archived())
	require.NotNil(t, got.Push)
	require.Equal(t, "/run/vapid/repuestos.key", got.Push.PrivateKeyFile)
	require.Equal(t, []string{"push.example"}, got.Push.AllowedHosts)
	require.Equal(t, notifier.RateLimits{EmailPerMinute: 10, PushPerMinute: 20, EmailPerDay: 500}, *got.Limits)
}

func TestSeedingNeverOverwritesWhatIsThere(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	require.NoError(t, store.SeedApplication(t.Context(), seedApp()))

	changed := seedApp()
	changed.Push.Subscriber = "mailto:other@example.com"
	changed.Limits.EmailPerMinute = 1
	require.NoError(t, store.SeedApplication(t.Context(), changed))

	apps, err := store.ListApplications(t.Context())
	require.NoError(t, err)
	require.Len(t, apps, 1)
	require.Equal(t, "mailto:ops@repuestos.example", apps[0].Push.Subscriber)
	require.Equal(t, 10, apps[0].Limits.EmailPerMinute)
}

func TestAnApplicationWithNoPushOrLimitsListsWithNeither(t *testing.T) {
	t.Parallel()
	store := newStore(t)

	require.NoError(t, store.SeedApplication(t.Context(), notifier.Application{Code: "plain", CreatedAt: time.Now().UTC()}))

	apps, err := store.ListApplications(t.Context())
	require.NoError(t, err)
	require.Len(t, apps, 1)
	require.Nil(t, apps[0].Push)
	require.Nil(t, apps[0].Limits)
}

func TestASavedSenderAloneDoesNotRegisterAnApplication(t *testing.T) {
	t.Parallel()
	store := newStore(t)

	// Migration 00011 backfills the rows that existed; a sender saved afterwards does not register an
	// application by itself.
	require.NoError(t, store.PutSender(t.Context(), notifier.SenderSettings{
		Application: "late", From: "a@late.example", UpdatedAt: time.Now().UTC(),
	}))
	apps, err := store.ListApplications(t.Context())
	require.NoError(t, err)
	require.Empty(t, apps)
}
