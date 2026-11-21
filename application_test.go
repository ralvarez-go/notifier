package notifier_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"go.ralva.dev/notifier"
)

// fakeApplications is an in-memory ApplicationStore.
type fakeApplications struct {
	err  error
	apps []notifier.Application
}

func (f *fakeApplications) ListApplications(context.Context) ([]notifier.Application, error) {
	return f.apps, f.err
}

func (f *fakeApplications) SeedApplication(context.Context, notifier.Application) error { return nil }

func TestTheBookReportsRegisteredAndArchivedApplications(t *testing.T) {
	t.Parallel()

	archived := time.Now()
	store := &fakeApplications{apps: []notifier.Application{
		{Code: "live", Limits: &notifier.RateLimits{EmailPerMinute: 5}},
		{Code: "gone", ArchivedAt: &archived},
	}}
	book, err := notifier.NewApplicationBook(t.Context(), store, nil)
	require.NoError(t, err)

	require.True(t, book.Registered("live"))
	require.False(t, book.Registered("gone"))
	require.True(t, book.Archived("gone"))
	require.False(t, book.Registered("unknown"))
	require.False(t, book.Archived("unknown"))

	limits, ok := book.Limits("live")
	require.True(t, ok)
	require.Equal(t, 5, limits.EmailPerMinute)
	_, ok = book.Limits("gone")
	require.False(t, ok)
}

func TestAFailedFirstLoadStopsTheService(t *testing.T) {
	t.Parallel()

	_, err := notifier.NewApplicationBook(t.Context(), &fakeApplications{err: errors.New("db down")}, nil)
	require.Error(t, err)
}

func TestAFailedRefreshKeepsTheLastSnapshot(t *testing.T) {
	t.Parallel()

	store := &fakeApplications{apps: []notifier.Application{{Code: "live"}}}
	book, err := notifier.NewApplicationBook(t.Context(), store, nil)
	require.NoError(t, err)

	store.err = errors.New("db down")
	require.Error(t, book.Refresh(t.Context()))
	require.True(t, book.Registered("live"), "the last good snapshot stays")
}

func TestTheCatalogPrefersTheRegisteredLimits(t *testing.T) {
	t.Parallel()

	base := notifier.NewStaticCatalog([]notifier.AppInfo{{Name: "finance", Limits: notifier.RateLimits{EmailPerMinute: 1}}})
	book, err := notifier.NewApplicationBook(t.Context(), &fakeApplications{apps: []notifier.Application{
		{Code: "finance", Limits: &notifier.RateLimits{EmailPerMinute: 9}},
		{Code: "repuestos", Limits: &notifier.RateLimits{EmailPerMinute: 3}},
	}}, nil)
	require.NoError(t, err)

	catalog := notifier.NewSenderCatalog(base, nil).WithApplications(book)
	require.Equal(t, 9, catalog.Limits("finance").EmailPerMinute, "the table wins over the file")
	require.Equal(t, 3, catalog.Limits("repuestos").EmailPerMinute, "no file entry needed")
	require.Zero(t, catalog.Limits("unknown").EmailPerMinute)
}
