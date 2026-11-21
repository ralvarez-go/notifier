package webpush_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	libwebpush "go.ralva.dev/lib/webpush"

	"go.ralva.dev/notifier"
	"go.ralva.dev/notifier/channel/webpush"
)

// fakeRegistry hands out senders for registered applications.
type fakeRegistry struct {
	senders  map[string]libwebpush.Sender
	archived map[string]bool
}

func (f fakeRegistry) PushSender(application string) (libwebpush.Sender, bool) {
	sender, ok := f.senders[application]

	return sender, ok
}

func (f fakeRegistry) Archived(application string) bool { return f.archived[application] }

func TestARegisteredApplicationWithoutAFileEntryGetsItsRegisteredSender(t *testing.T) {
	t.Parallel()

	sender := &fakeSender{}
	router := webpush.NewRouter(nil).WithRegistry(fakeRegistry{senders: map[string]libwebpush.Sender{"repuestos": sender}})

	require.NoError(t, router.SendPush(t.Context(), "repuestos", notifier.PushMessage{Recipient: "https://push.example/x", Title: "t"}))
	require.Equal(t, "https://push.example/x", sender.subscription.Endpoint)
}

func TestAnArchivedApplicationDoesNotPush(t *testing.T) {
	t.Parallel()

	sender := &fakeSender{}
	router := webpush.NewRouter(map[string]libwebpush.Sender{"finance": sender}).
		WithRegistry(fakeRegistry{archived: map[string]bool{"finance": true}})

	err := router.SendPush(t.Context(), "finance", notifier.PushMessage{Recipient: "https://push.example/x"})
	require.ErrorIs(t, err, notifier.ErrNoSender)
	require.Empty(t, sender.subscription.Endpoint)
}
