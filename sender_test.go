package notifier_test

import (
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"go.ralvarez.dev/corekit"

	"go.ralvarez.dev/notifier"
)

func TestSenderSettingsValidate(t *testing.T) {
	t.Parallel()

	require.NoError(t, notifier.SenderSettings{From: "no-reply@example.com", FromName: "Shop", ReplyTo: "help@example.com", DKIMSelector: "s1"}.Validate())
	require.Error(t, notifier.SenderSettings{From: ""}.Validate())
	require.Error(t, notifier.SenderSettings{From: "Shop <no-reply@example.com>"}.Validate(), "the name goes in its own field")
	require.Error(t, notifier.SenderSettings{From: "no-reply@example.com", FromName: "a\r\nBcc: x@example.com"}.Validate())
	require.Error(t, notifier.SenderSettings{From: "no-reply@example.com", ReplyTo: "nope"}.Validate())
	require.Error(t, notifier.SenderSettings{From: "no-reply@example.com", DKIMSelector: "a b"}.Validate())
	require.Equal(t, `"Shop" <no-reply@example.com>`, notifier.SenderSettings{From: "no-reply@example.com", FromName: "Shop"}.Formatted())
	require.Equal(t, "no-reply@example.com", notifier.SenderSettings{From: "no-reply@example.com"}.Formatted())
}

type senderFixture struct {
	*consoleFixture
	book *notifier.SenderBook
}

func newSenderFixture(t *testing.T) *senderFixture {
	t.Helper()

	cf := newConsoleFixture(t)
	base := notifier.NewStaticCatalog([]notifier.AppInfo{
		{Name: "finance", Email: &notifier.EmailInfo{From: "Finance <noreply@example.com>", DKIMSelector: "s1"}},
		{Name: "pushonly", Push: &notifier.PushInfo{Subscriber: "mailto:ops@example.com"}},
	})
	book, err := notifier.NewSenderBook(t.Context(), cf.repo, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	cf.console = notifier.NewConsole(notifier.ConsoleConfig{ //nolint:exhaustruct // defaults for the rest
		Store: cf.repo, Inspector: cf.repo, Sender: cf.service, Usage: cf.repo, Worker: cf.worker,
		Catalog: notifier.NewSenderCatalog(base, book), Senders: book, Resolver: cf.resolver,
		History: notifier.NewQueueHistory(3), Logger: slog.New(slog.DiscardHandler),
		Now: func() time.Time { return cf.now },
	})

	return &senderFixture{consoleFixture: cf, book: book}
}

func TestASavedSenderReplacesTheFilesAndShowsInTheCatalog(t *testing.T) {
	t.Parallel()
	f := newSenderFixture(t)

	apps := f.console.Applications()
	require.Equal(t, notifier.SenderFromFile, apps[0].Email.Source)

	info, report, err := f.console.UpdateSender(t.Context(), "op-1", notifier.SenderSettings{
		Application: "finance", From: " billing@example.org ", FromName: "Billing", ReplyTo: "help@example.org", DKIMSelector: "k2",
	})
	require.NoError(t, err)
	require.Equal(t, notifier.SenderFromConsole, info.Email.Source)
	require.Equal(t, `"Billing" <billing@example.org>`, info.Email.From, "the address is trimmed")
	require.Equal(t, "help@example.org", info.Email.ReplyTo)
	require.Equal(t, "k2", info.Email.DKIMSelector)
	require.Equal(t, "op-1", info.Email.UpdatedBy)
	require.Equal(t, "example.org", report.Domain, "the domain check runs on the saved address")

	saved, ok := f.book.Sender("finance")
	require.True(t, ok)
	require.Equal(t, "billing@example.org", saved.From)
	require.Equal(t, f.now.UTC(), saved.UpdatedAt)

	again, err := f.console.Application(t.Context(), "finance")
	require.NoError(t, err)
	require.Equal(t, notifier.SenderFromConsole, again.Info.Email.Source)
}

func TestResetSenderGoesBackToTheFile(t *testing.T) {
	t.Parallel()
	f := newSenderFixture(t)

	_, _, err := f.console.UpdateSender(t.Context(), "op-1", notifier.SenderSettings{Application: "finance", From: "billing@example.org"})
	require.NoError(t, err)
	info, report, err := f.console.ResetSender(t.Context(), "op-1", "finance")
	require.NoError(t, err)
	require.Equal(t, notifier.SenderFromFile, info.Email.Source)
	require.Equal(t, "Finance <noreply@example.com>", info.Email.From)
	require.Equal(t, "example.com", report.Domain)
	_, ok := f.book.Sender("finance")
	require.False(t, ok)
}

func TestUpdateSenderRefusesWhatItCannotApply(t *testing.T) {
	t.Parallel()
	f := newSenderFixture(t)

	for name, settings := range map[string]notifier.SenderSettings{
		"unknown application": {Application: "ghost", From: "a@example.org"},
		"no email channel":    {Application: "pushonly", From: "a@example.org"},
		"bad address":         {Application: "finance", From: "nope"},
	} {
		_, _, err := f.console.UpdateSender(t.Context(), "op-1", settings)
		require.Error(t, err, name)
	}
	var coreErr *corekit.Error
	_, _, err := f.console.UpdateSender(t.Context(), "op-1", notifier.SenderSettings{Application: "ghost", From: "a@example.org"})
	require.ErrorAs(t, err, &coreErr)
	require.Equal(t, corekit.KindNotFound, coreErr.Kind)

	_, ok := f.book.Sender("finance")
	require.False(t, ok, "a refused edit saves nothing")
}
