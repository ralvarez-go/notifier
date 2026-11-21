package notifier

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/mail"
	"strings"
	"sync"
	"time"
	"unicode"

	"go.ralva.dev/lib/errkind"
)

// SenderSource says where an application's sender settings come from.
type SenderSource int

const (
	// SenderFromFile is the apps file.
	SenderFromFile SenderSource = iota
	// SenderFromConsole is a row saved in the console; it replaces the file's sender settings
	// as a whole.
	SenderFromConsole
)

// SenderSettings is an application's sender identity, edited in the console. It holds no
// secret; the relay and its credentials stay in the service's configuration.
type SenderSettings struct {
	UpdatedAt   time.Time
	Application string
	// From is the bare sender address.
	From string
	// FromName is the optional display name.
	FromName string
	// ReplyTo is the optional reply-to address.
	ReplyTo string
	// DKIMSelector is the optional selector the DKIM check looks up.
	DKIMSelector string
	UpdatedBy    string
}

// Formatted is the sender as "Name <address>", or the bare address when it has no name.
func (s SenderSettings) Formatted() string {
	if s.FromName == "" {
		return s.From
	}

	return (&mail.Address{Name: s.FromName, Address: s.From}).String()
}

// Validate reports why the settings could not send mail, or nil.
func (s SenderSettings) Validate() error {
	address, err := mail.ParseAddress(s.From)
	if err != nil || address.Address != s.From || address.Name != "" {
		return errors.New("the sender must be a bare email address")
	}
	if strings.ContainsFunc(s.FromName, unicode.IsControl) {
		return errors.New("the sender name has characters an address cannot carry")
	}
	if s.FromName != "" {
		parsed, parseErr := mail.ParseAddress((&mail.Address{Name: s.FromName, Address: s.From}).String())
		if parseErr != nil || parsed.Name != s.FromName {
			return errors.New("the sender name has characters an address cannot carry")
		}
	}
	if s.ReplyTo != "" {
		reply, replyErr := mail.ParseAddress(s.ReplyTo)
		if replyErr != nil || reply.Address != s.ReplyTo || reply.Name != "" {
			return errors.New("the reply-to must be a bare email address")
		}
	}
	if strings.ContainsAny(s.DKIMSelector, " \t\r\n") {
		return errors.New("the DKIM selector must not contain whitespace")
	}

	return nil
}

// SenderStore keeps the console-edited sender settings. A stored entry replaces the apps
// file's sender settings for its application.
type SenderStore interface {
	// ListSenders returns every entry, ordered by application.
	ListSenders(ctx context.Context) ([]SenderSettings, error)
	// PutSender creates or replaces the application's entry.
	PutSender(ctx context.Context, settings SenderSettings) error
	// DeleteSender removes the application's entry, reporting whether there was one.
	DeleteSender(ctx context.Context, application string) (bool, error)
}

// SenderBook is a read-through snapshot of the sender store: the send path and the catalog
// read it without I/O, and it is refreshed on every write and on a timer, so an edit made on
// one replica reaches the others within one interval.
type SenderBook struct {
	store  SenderStore
	logger *slog.Logger
	snap   map[string]SenderSettings
	mu     sync.RWMutex
}

// NewSenderBook returns a book over the store, loaded once. A failed first load is returned:
// the service should not start sending from the wrong addresses.
func NewSenderBook(ctx context.Context, store SenderStore, logger *slog.Logger) (*SenderBook, error) {
	if logger == nil {
		logger = slog.Default()
	}
	book := &SenderBook{store: store, logger: logger, snap: map[string]SenderSettings{}}
	if err := book.Refresh(ctx); err != nil {
		return nil, err
	}

	return book, nil
}

// Refresh reloads the snapshot from the store.
func (b *SenderBook) Refresh(ctx context.Context) error {
	rows, err := b.store.ListSenders(ctx)
	if err != nil {
		return fmt.Errorf("notifier: load sender settings: %w", err)
	}
	snap := make(map[string]SenderSettings, len(rows))
	for _, row := range rows {
		snap[row.Application] = row
	}
	b.mu.Lock()
	b.snap = snap
	b.mu.Unlock()

	return nil
}

// Run refreshes the snapshot every interval until ctx ends. A failed refresh keeps the last
// snapshot and is logged.
func (b *SenderBook) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := b.Refresh(ctx); err != nil && ctx.Err() == nil {
				b.logger.WarnContext(ctx, "sender settings not refreshed; keeping the last", "error", err)
			}
		}
	}
}

// Sender returns the application's saved settings, if it has any.
func (b *SenderBook) Sender(application string) (SenderSettings, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	settings, ok := b.snap[application]

	return settings, ok
}

// Put saves the settings and refreshes the snapshot.
func (b *SenderBook) Put(ctx context.Context, settings SenderSettings) error {
	if err := b.store.PutSender(ctx, settings); err != nil {
		return fmt.Errorf("notifier: save sender settings: %w", err)
	}

	return b.Refresh(ctx)
}

// Delete removes the application's settings and refreshes the snapshot.
func (b *SenderBook) Delete(ctx context.Context, application string) error {
	if _, err := b.store.DeleteSender(ctx, application); err != nil {
		return fmt.Errorf("notifier: reset sender settings: %w", err)
	}

	return b.Refresh(ctx)
}

// SenderCatalog is a Catalog that shows the saved sender settings over the apps file's. Only an
// application that has an email channel in the file can have its sender replaced: the relay is
// the service's, not the application's.
type SenderCatalog struct {
	base *StaticCatalog
	book *SenderBook
	apps *ApplicationBook
}

// SenderCatalog is a Catalog and the worker's source of rate limits.
var _ Catalog = (*SenderCatalog)(nil)

// NewSenderCatalog layers the book over the base catalog.
func NewSenderCatalog(base *StaticCatalog, book *SenderBook) *SenderCatalog {
	return &SenderCatalog{base: base, book: book}
}

// WithApplications makes the catalog prefer the registered applications' rate limits: the seed
// copies the file's, so they agree until an operator changes one.
func (c *SenderCatalog) WithApplications(apps *ApplicationBook) *SenderCatalog {
	c.apps = apps

	return c
}

// merge applies the saved sender settings to one application.
func (c *SenderCatalog) merge(info AppInfo) AppInfo {
	if info.Email == nil {
		return info
	}
	if saved, ok := c.book.Sender(info.Name); ok {
		email := *info.Email
		email.From, email.ReplyTo, email.DKIMSelector = saved.Formatted(), saved.ReplyTo, saved.DKIMSelector
		email.Source, email.UpdatedAt, email.UpdatedBy = SenderFromConsole, saved.UpdatedAt, saved.UpdatedBy
		info.Email = &email
	}

	return info
}

// Applications returns every configured application ordered by name.
func (c *SenderCatalog) Applications() []AppInfo {
	apps := c.base.Applications()
	for i := range apps {
		apps[i] = c.merge(apps[i])
	}

	return apps
}

// Application returns one configured application by name.
func (c *SenderCatalog) Application(name string) (AppInfo, bool) {
	info, ok := c.base.Application(name)
	if !ok {
		return AppInfo{}, false
	}

	return c.merge(info), true
}

// Limits returns an application's rate limits.
func (c *SenderCatalog) Limits(application string) RateLimits {
	if c.apps != nil {
		if limits, ok := c.apps.Limits(application); ok {
			return limits
		}
	}

	return c.base.Limits(application)
}

// UpdateSender saves the application's sender settings and checks the domain of the saved
// address. It reports KindNotFound for an unknown application and KindInvalid when the
// application has no email channel or the settings could not send mail. A weak domain check
// does not undo the save.
func (c *Console) UpdateSender(ctx context.Context, operator string, settings SenderSettings) (AppInfo, DomainReport, error) {
	if c.cfg.Senders == nil {
		return AppInfo{}, DomainReport{}, invalid("sender settings cannot be edited here")
	}
	info, err := c.app(settings.Application)
	if err != nil {
		return AppInfo{}, DomainReport{}, err
	}
	if info.Email == nil {
		return AppInfo{}, DomainReport{}, invalid("application has no email channel")
	}
	settings.From, settings.FromName = strings.TrimSpace(settings.From), strings.TrimSpace(settings.FromName)
	settings.ReplyTo, settings.DKIMSelector = strings.TrimSpace(settings.ReplyTo), strings.TrimSpace(settings.DKIMSelector)
	if err = settings.Validate(); err != nil {
		return AppInfo{}, DomainReport{}, errkind.New(errkind.KindInvalid, err)
	}
	settings.UpdatedAt, settings.UpdatedBy = c.cfg.Now().UTC(), operator

	if err = c.cfg.Senders.Put(ctx, settings); err != nil {
		return AppInfo{}, DomainReport{}, err
	}
	c.audit(ctx, "sender_update", operator, "application", settings.Application)

	return c.afterSenderChange(ctx, settings.Application)
}

// ResetSender discards the application's saved sender settings so the apps file's apply again.
func (c *Console) ResetSender(ctx context.Context, operator, application string) (AppInfo, DomainReport, error) {
	if c.cfg.Senders == nil {
		return AppInfo{}, DomainReport{}, invalid("sender settings cannot be edited here")
	}
	if _, err := c.app(application); err != nil {
		return AppInfo{}, DomainReport{}, err
	}
	if err := c.cfg.Senders.Delete(ctx, application); err != nil {
		return AppInfo{}, DomainReport{}, err
	}
	c.audit(ctx, "sender_reset", operator, "application", application)

	return c.afterSenderChange(ctx, application)
}

// afterSenderChange returns the application as it is now with a fresh domain check.
func (c *Console) afterSenderChange(ctx context.Context, application string) (AppInfo, DomainReport, error) {
	info, err := c.app(application)
	if err != nil {
		return AppInfo{}, DomainReport{}, err
	}
	report, err := c.CheckDomain(ctx, application)
	if err != nil {
		return AppInfo{}, DomainReport{}, err
	}

	return info, report, nil
}
