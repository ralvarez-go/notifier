package mail_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"go.ralva.dev/lib/email"

	"go.ralva.dev/notifier"
	"go.ralva.dev/notifier/channel/mail"
)

// fakeRegistry says which applications are registered and which archived.
type fakeRegistry struct {
	registered map[string]bool
	archived   map[string]bool
}

func (f fakeRegistry) Registered(application string) bool { return f.registered[application] }
func (f fakeRegistry) Archived(application string) bool   { return f.archived[application] }

// savedSenders answers the saved sender settings per application.
type savedSenders map[string]notifier.SenderSettings

func (s savedSenders) Sender(application string) (notifier.SenderSettings, bool) {
	settings, ok := s[application]

	return settings, ok
}

func message() notifier.EmailMessage {
	return notifier.EmailMessage{Recipient: "to@example.com", Subject: "s", Body: "b", DeliveryID: "d1"}
}

func TestARegisteredApplicationWithoutAFileEntrySendsThroughTheSharedRelay(t *testing.T) {
	t.Parallel()

	relay := &fakeMailer{}
	built := 0
	router := mail.NewRouter(nil).
		WithOverrides(savedSenders{"repuestos": {Application: "repuestos", From: "no-reply@repuestos.example", FromName: "Repuestos"}}).
		WithRegistry(fakeRegistry{registered: map[string]bool{"repuestos": true}}, func(email.Address) (email.Mailer, error) {
			built++

			return relay, nil
		})

	require.NoError(t, router.SendEmail(t.Context(), "repuestos", message()))
	require.NoError(t, router.SendEmail(t.Context(), "repuestos", message()))
	require.Len(t, relay.sent, 2)
	require.Contains(t, relay.sent[0].From.String(), "no-reply@repuestos.example")
	require.Equal(t, 1, built, "the relay is built once and shared")
}

func TestAnUnregisteredApplicationWithoutAFileEntryHasNoSender(t *testing.T) {
	t.Parallel()

	router := mail.NewRouter(nil).
		WithOverrides(savedSenders{"ghost": {Application: "ghost", From: "a@ghost.example"}}).
		WithRegistry(fakeRegistry{}, func(email.Address) (email.Mailer, error) { return &fakeMailer{}, nil })

	err := router.SendEmail(t.Context(), "ghost", message())
	require.ErrorIs(t, err, notifier.ErrNoSender)
}

func TestAnArchivedApplicationDoesNotSendEvenWithAFileEntry(t *testing.T) {
	t.Parallel()

	router, mailer := newRouter(t)
	router.WithRegistry(fakeRegistry{archived: map[string]bool{"finance": true}}, nil)

	err := router.SendEmail(t.Context(), "finance", message())
	require.ErrorIs(t, err, notifier.ErrNoSender)
	require.Empty(t, mailer.sent)
}

func TestARelayThatCannotBeBuiltFailsTheSendWithoutPanicking(t *testing.T) {
	t.Parallel()

	router := mail.NewRouter(nil).
		WithOverrides(savedSenders{"repuestos": {Application: "repuestos", From: "a@repuestos.example"}}).
		WithRegistry(fakeRegistry{registered: map[string]bool{"repuestos": true}}, func(email.Address) (email.Mailer, error) {
			return nil, errors.New("smtp host not set")
		})

	require.Error(t, router.SendEmail(t.Context(), "repuestos", message()))
}
