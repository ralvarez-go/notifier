package notifier

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"strings"
	"time"

	"go.ralva.dev/lib/errkind"
)

const (
	// throughputWindow is how far back the queue's throughput is averaged.
	throughputWindow = 5 * time.Minute
	// applicationDetailDays is the window of an application's detail statistics.
	applicationDetailDays = 7
	// recentDeliveries is how many recent deliveries an application's detail lists.
	recentDeliveries = 10
	// maxApplicationName bounds an application name accepted for pause state.
	maxApplicationName = 100
	// maxFailureWindow bounds the failures analysis window.
	maxFailureWindow = 90 * 24 * time.Hour
	// minFailureWindow is the shortest failures analysis window.
	minFailureWindow = time.Minute
)

// UsageReader reads how much an application has sent. Outbox satisfies it.
type UsageReader interface {
	SentSince(ctx context.Context, application string, channel Channel, since time.Time) (int, error)
}

// ConsoleConfig wires the operator console's use cases.
type ConsoleConfig struct {
	// Store, Inspector, Sender, Usage, Catalog and Worker are required.
	Store     ConsoleStore
	Inspector Inspector
	Sender    TestSender
	Usage     UsageReader
	Catalog   Catalog
	Worker    WorkerInfo
	// Senders, when set, lets operators replace an application's sender settings.
	Senders *SenderBook
	// Resolver looks up the sender-domain records; nil means the system resolver.
	Resolver Resolver
	// History, when set, backs the queue-depth chart.
	History *QueueHistory
	// Logger receives the audit log of operator actions. Nil means slog.Default().
	Logger *slog.Logger
	// Now supplies the clock; nil means time.Now.
	Now func() time.Time
	// OnDomainReport, when set, sees every sender-domain check, scheduled or on demand (the
	// metrics hook).
	OnDomainReport func(application string, report DomainReport)
	// Probes are the external dependency checks of Health.
	Probes []Probe
	// StaleAfter, OldestWarn and OldestFail grade the worker and queue health
	// checks; zero selects a default.
	StaleAfter time.Duration
	OldestWarn time.Duration
	OldestFail time.Duration
}

// Console is the operator console's use cases: investigation (detail, dead
// letters, failures), control (retry, discard, pause), configuration views
// (applications, limits, domain checks), test send, health and export. A
// transport wraps it; it holds no HTTP or RPC types.
type Console struct {
	cfg ConsoleConfig
}

// NewConsole returns the console use cases.
func NewConsole(cfg ConsoleConfig) *Console {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Resolver == nil {
		cfg.Resolver = net.DefaultResolver
	}
	if cfg.StaleAfter <= 0 {
		cfg.StaleAfter = defaultWorkerStaleAfter
	}
	if cfg.OldestWarn <= 0 {
		cfg.OldestWarn = defaultOldestWarn
	}
	if cfg.OldestFail <= 0 {
		cfg.OldestFail = defaultOldestFail
	}

	return &Console{cfg: cfg}
}

// invalid is a KindInvalid error with the message.
func invalid(message string) error {
	return errkind.New(errkind.KindInvalid, errors.New(message))
}

// Detail returns a delivery with its attempt timeline and payload metadata. The
// message body is never part of it.
func (c *Console) Detail(ctx context.Context, id string) (DeliveryDetail, error) {
	if strings.TrimSpace(id) == "" {
		return DeliveryDetail{}, invalid("delivery id is required")
	}

	detail, err := c.cfg.Store.Detail(ctx, id)
	if err != nil {
		return DeliveryDetail{}, err
	}
	detail.Meta.MaxAttempts = c.cfg.Worker.MaxAttempts()

	return detail, nil
}

// audit logs an operator action to the service log. It never carries a message
// body or recipient.
func (c *Console) audit(ctx context.Context, action, operator string, attrs ...any) {
	c.cfg.Logger.InfoContext(ctx, "console action", append([]any{"action", action, "operator", operator}, attrs...)...)
}

// app returns the configured application or a KindNotFound error.
func (c *Console) app(name string) (AppInfo, error) {
	info, ok := c.cfg.Catalog.Application(name)
	if !ok {
		return AppInfo{}, errkind.New(errkind.KindNotFound, errors.New("application not configured"))
	}

	return info, nil
}

// OldestJob returns the pending job that has waited longest, and whether the queue has one.
func (c *Console) OldestJob(ctx context.Context) (OldestJob, bool, error) {
	return c.cfg.Store.OldestJob(ctx)
}

// CountDeliveries counts the deliveries a filter matches, up to MaxCount.
func (c *Console) CountDeliveries(ctx context.Context, filter AdminFilter) (int, error) {
	return c.cfg.Inspector.CountAll(ctx, filter)
}

// MaxAttempts is how many sends are tried before a delivery fails.
func (c *Console) MaxAttempts() int {
	return c.cfg.Worker.MaxAttempts()
}

// WorkerLastPass is when the delivery worker last finished a pass; zero before the first.
func (c *Console) WorkerLastPass() time.Time {
	return c.cfg.Worker.LastPass()
}
