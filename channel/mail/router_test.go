package mail_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"go.ralvarez.dev/email"

	"go.ralvarez.dev/notifier"
	"go.ralvarez.dev/notifier/channel/mail"
)

// fakeMailer records the messages it is asked to send.
type fakeMailer struct {
	err  error
	sent []email.Message
}

func (f *fakeMailer) Send(_ context.Context, msg email.Message) error {
	f.sent = append(f.sent, msg)

	return f.err
}

func newRouter(t *testing.T) (*mail.Router, *fakeMailer) {
	t.Helper()

	from, err := email.NewAddress("no-reply@finance.example", "Finance")
	require.NoError(t, err)
	mailer := &fakeMailer{}

	return mail.NewRouter(map[string]mail.Sender{
		"finance": {Mailer: mailer, From: from},
	}), mailer
}

func TestSendsFromTheApplicationsAddressWithAStableMessageID(t *testing.T) {
	t.Parallel()

	router, mailer := newRouter(t)
	msg := notifier.EmailMessage{DeliveryID: "d-1", Recipient: "user@example.com", Subject: "hi", Body: "there"}

	require.NoError(t, router.SendEmail(t.Context(), "finance", msg))
	require.NoError(t, router.SendEmail(t.Context(), "finance", msg))

	require.Len(t, mailer.sent, 2)
	require.Contains(t, mailer.sent[0].From.String(), "no-reply@finance.example")
	require.Equal(t, "<d-1@finance.example>", mailer.sent[0].MessageID)
	require.Equal(t, mailer.sent[0].MessageID, mailer.sent[1].MessageID, "every attempt of one send has one Message-ID")
	require.Equal(t, "hi", mailer.sent[0].Subject)
	require.Equal(t, "there", mailer.sent[0].Text)
}

func TestAnApplicationWithoutASenderIsAPermanentFailure(t *testing.T) {
	t.Parallel()

	router, _ := newRouter(t)

	err := router.SendEmail(t.Context(), "gym", notifier.EmailMessage{Recipient: "user@example.com"}) //nolint:exhaustruct // minimal message
	require.ErrorIs(t, err, notifier.ErrNoSender)

	var classified interface{ IsPermanent() bool }
	require.True(t, errors.As(err, &classified) && classified.IsPermanent())
}

func TestAnInvalidRecipientIsAPermanentFailure(t *testing.T) {
	t.Parallel()

	router, mailer := newRouter(t)

	err := router.SendEmail(t.Context(), "finance", notifier.EmailMessage{Recipient: "not-an-address"}) //nolint:exhaustruct // minimal message
	require.Error(t, err)

	var classified interface{ IsPermanent() bool }
	require.True(t, errors.As(err, &classified) && classified.IsPermanent())
	require.Empty(t, mailer.sent, "nothing is sent to an invalid address")
}

func TestAMailerFailureKeepsItsClassification(t *testing.T) {
	t.Parallel()

	router, mailer := newRouter(t)
	mailer.err = errors.New("connection reset")

	err := router.SendEmail(t.Context(), "finance", notifier.EmailMessage{Recipient: "user@example.com"}) //nolint:exhaustruct // minimal message
	require.ErrorIs(t, err, mailer.err, "the cause is wrapped, so the worker's classifier sees it")
}

type fakeOverrides map[string]notifier.SenderSettings

func (f fakeOverrides) Sender(application string) (notifier.SenderSettings, bool) {
	settings, ok := f[application]

	return settings, ok
}

func TestASavedSenderReplacesTheConfiguredOneAtSendTime(t *testing.T) {
	t.Parallel()

	router, mailer := newRouter(t)
	overrides := fakeOverrides{}
	router.WithOverrides(overrides)
	msg := notifier.EmailMessage{DeliveryID: "d-1", Recipient: "user@example.com", Subject: "hi", Body: "there"}

	require.NoError(t, router.SendEmail(t.Context(), "finance", msg))
	require.Contains(t, mailer.sent[0].From.String(), "no-reply@finance.example")

	overrides["finance"] = notifier.SenderSettings{From: "billing@finance.example", FromName: "Billing", ReplyTo: "help@finance.example"}
	require.NoError(t, router.SendEmail(t.Context(), "finance", msg))
	require.Contains(t, mailer.sent[1].From.String(), "billing@finance.example")
	require.NotNil(t, mailer.sent[1].ReplyTo)
	require.Contains(t, mailer.sent[1].ReplyTo.String(), "help@finance.example")

	delete(overrides, "finance")
	require.NoError(t, router.SendEmail(t.Context(), "finance", msg))
	require.Contains(t, mailer.sent[2].From.String(), "no-reply@finance.example", "a reset goes back to the configured sender")
}

func TestUnusableSavedSettingsFallBackToTheConfiguredSender(t *testing.T) {
	t.Parallel()

	router, mailer := newRouter(t)
	router.WithOverrides(fakeOverrides{"finance": {From: "not an address"}})

	require.NoError(t, router.SendEmail(t.Context(), "finance", notifier.EmailMessage{Recipient: "user@example.com", Subject: "s", Body: "b"}))
	require.Contains(t, mailer.sent[0].From.String(), "no-reply@finance.example")
}
