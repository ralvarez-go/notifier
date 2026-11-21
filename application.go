package notifier

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// PushSettings is a registered application's web-push identity. The private key is never held
// here: PrivateKeyFile is a path to a mounted file.
type PushSettings struct {
	UpdatedAt      time.Time
	Subscriber     string
	PublicKey      string
	PrivateKeyFile string
	UpdatedBy      string
	AllowedHosts   []string
}

// Application is one registered application: the act of registering it, and the channel settings
// that belong to it. The email sender stays in SenderSettings. A nil Push means no push channel;
// a nil Limits means unlimited.
type Application struct {
	CreatedAt  time.Time
	ArchivedAt *time.Time
	Push       *PushSettings
	Limits     *RateLimits
	Code       string
	CreatedBy  string
}

// Archived reports whether the application no longer accepts sends.
func (a Application) Archived() bool {
	return a.ArchivedAt != nil
}

// ApplicationStore keeps the registered applications.
type ApplicationStore interface {
	// ListApplications returns every application with its push settings and limits, ordered by
	// code.
	ListApplications(ctx context.Context) ([]Application, error)
	// SeedApplication inserts what the store is missing for the application: its registration,
	// push settings and limits. It never overwrites a row, so a boot after a console edit leaves the
	// edit alone, and one interrupted halfway is finished by the next. The sender is not seeded: the
	// apps file stays the base for an application that has an email entry, and a saved sender row
	// means the console edited it.
	SeedApplication(ctx context.Context, app Application) error
}

// ApplicationBook is a read-through snapshot of the registered applications, refreshed like the
// SenderBook: the send path reads it without I/O, and a change made on one replica reaches the
// others within one interval.
type ApplicationBook struct {
	store  ApplicationStore
	logger *slog.Logger
	snap   map[string]Application
	mu     sync.RWMutex
}

// NewApplicationBook returns a book over the store, loaded once. A failed first load is returned:
// the service should not start sending with the wrong applications.
func NewApplicationBook(ctx context.Context, store ApplicationStore, logger *slog.Logger) (*ApplicationBook, error) {
	if logger == nil {
		logger = slog.Default()
	}
	book := &ApplicationBook{store: store, logger: logger, snap: map[string]Application{}}
	if err := book.Refresh(ctx); err != nil {
		return nil, err
	}

	return book, nil
}

// Refresh reloads the snapshot from the store.
func (b *ApplicationBook) Refresh(ctx context.Context) error {
	rows, err := b.store.ListApplications(ctx)
	if err != nil {
		return fmt.Errorf("notifier: load applications: %w", err)
	}
	snap := make(map[string]Application, len(rows))
	for _, row := range rows {
		snap[row.Code] = row
	}
	b.mu.Lock()
	b.snap = snap
	b.mu.Unlock()

	return nil
}

// Run refreshes the snapshot every interval until ctx ends. A failed refresh keeps the last
// snapshot and is logged.
func (b *ApplicationBook) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := b.Refresh(ctx); err != nil && ctx.Err() == nil {
				b.logger.WarnContext(ctx, "applications not refreshed; keeping the last", "error", err)
			}
		}
	}
}

// Application returns the registered application, if there is one.
func (b *ApplicationBook) Application(code string) (Application, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	app, ok := b.snap[code]

	return app, ok
}

// Registered reports whether the application is registered and not archived.
func (b *ApplicationBook) Registered(code string) bool {
	app, ok := b.Application(code)

	return ok && !app.Archived()
}

// Archived reports whether the application is registered and archived.
func (b *ApplicationBook) Archived(code string) bool {
	app, ok := b.Application(code)

	return ok && app.Archived()
}

// Limits returns the registered application's rate limits, and whether it has any.
func (b *ApplicationBook) Limits(code string) (RateLimits, bool) {
	app, ok := b.Application(code)
	if !ok || app.Limits == nil {
		return RateLimits{}, false
	}

	return *app.Limits, true
}
