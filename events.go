package notifier

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"go.ralvarez.dev/outbox"
)

// EventKind is which fact an OutcomeEvent reports. The names are the last token of
// the event's subject.
type EventKind string

const (
	// EventSent means the channel accepted the message.
	EventSent EventKind = "sent"
	// EventFailed means the delivery ended without being sent.
	EventFailed EventKind = "failed"
	// EventDeadLettered means a failed delivery was left for an operator. A failure
	// emits both this and EventFailed: they are two facts (it failed; it needs an
	// operator) that subscribers care about separately.
	EventDeadLettered EventKind = "dead_lettered"
	// EventRetried means an operator put a dead-lettered delivery back in the queue.
	EventRetried EventKind = "retried"
)

// OutcomeEvent is a delivery outcome announced to other services. It carries ids
// and short codes only: never the message body and never the recipient.
type OutcomeEvent struct {
	// OccurredAt is when the fact happened, not when it was published.
	OccurredAt time.Time
	// ID is the event's identity (UUID v7); a subscriber dedupes on it.
	ID string
	// Kind is which fact this is.
	Kind EventKind
	// AggregateID is the delivery the event is about; events of one delivery are
	// published in order.
	AggregateID string
	// Application is the application the delivery belongs to.
	Application string
	// Channel is the channel used.
	Channel Channel
	// IdempotencyKey is the caller's key, so a sender can correlate without the
	// recipient.
	IdempotencyKey string
	// Reason is the short failure code (failed and dead-lettered events).
	Reason string
	// OperatorID is who retried the delivery (retried events).
	OperatorID string
	// Attempts is the number of send attempts made.
	Attempts int
	// Tries is how many times publishing this event already failed.
	Tries int
}

// DeliveryRef identifies a delivery for the events written about it.
type DeliveryRef struct {
	ID             string
	Application    string
	Channel        Channel
	IdempotencyKey string
}

// NewOutcomeEvent builds an event for the delivery, minting its identity.
func NewOutcomeEvent(kind EventKind, ref DeliveryRef, at time.Time) (OutcomeEvent, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return OutcomeEvent{}, fmt.Errorf("notifier: new event id: %w", err)
	}

	return OutcomeEvent{
		OccurredAt:     at.UTC(),
		ID:             id.String(),
		Kind:           kind,
		AggregateID:    ref.ID,
		Application:    ref.Application,
		Channel:        ref.Channel,
		IdempotencyKey: ref.IdempotencyKey,
	}, nil
}

// EventBacklog is what the relay has yet to publish.
type EventBacklog struct {
	// Oldest is when the oldest unpublished event happened; zero when none is.
	Oldest time.Time
	// Unpublished is the number of events waiting for the relay.
	Unpublished int
	// Failed is the number of events parked because they can never be published.
	// They are not waiting for the relay: an operator retries them after a fix.
	Failed int
}

// FailedEvent is an outbox event the relay parked: the sink rejected it at
// encode or validation time, which no retry can fix. It waits for an operator.
type FailedEvent struct {
	// FailedAt is when the relay parked it.
	FailedAt time.Time
	// OccurredAt is when the fact it announces happened.
	OccurredAt time.Time
	// ID is the event's identity.
	ID string
	// Kind is which fact it is.
	Kind EventKind
	// AggregateID is the delivery the event is about.
	AggregateID string
	// Application is the application the delivery belongs to.
	Application string
	// Channel is the channel used.
	Channel Channel
	// FailureReason is the sink's refusal, for the operator.
	FailureReason string
	// Tries is how many publishes failed before it was parked.
	Tries int
}

// EventOutbox is the persistence port the relay uses. Events are written by the
// stores in the same transaction as the change they describe; this port only
// reads and settles them. It is safe for several relays to claim at once.
type EventOutbox interface {
	// ClaimEvents leases up to limit due events for lease, oldest first. An event
	// is not claimed while an earlier event of the same delivery is unpublished,
	// so a delivery's events stay in order even with several relays.
	ClaimEvents(ctx context.Context, now time.Time, limit int, lease time.Duration) ([]OutcomeEvent, error)
	// MarkEventPublished records that the broker accepted the event.
	MarkEventPublished(ctx context.Context, id string, now time.Time) error
	// RescheduleEvent leaves a failed publish for another try at next.
	RescheduleEvent(ctx context.Context, id string, next time.Time) error
	// ParkEvent marks an event the sink can never publish. It leaves the waiting
	// backlog and is not claimed again until RetryFailedEvent; its delivery's
	// later events keep waiting, in order, for that retry.
	ParkEvent(ctx context.Context, id string, at time.Time, reason string) error
	// FailedEvents returns the parked events, oldest failure first.
	FailedEvents(ctx context.Context, limit int) ([]FailedEvent, error)
	// RetryFailedEvent clears an event's failed state, resets its publish tries
	// and makes it due at now. It reports whether the event was parked.
	RetryFailedEvent(ctx context.Context, id string, now time.Time) (bool, error)
	// EventBacklog reports what is still waiting to be published.
	EventBacklog(ctx context.Context) (EventBacklog, error)
	// PruneEvents deletes up to limit published events older than before and
	// returns how many it removed.
	PruneEvents(ctx context.Context, before time.Time, limit int) (int, error)
}

// EventSink publishes one event to the broker and returns only once the broker
// has acknowledged it. Publishing the same event twice must be harmless (the
// adapter dedupes on the event id).
type EventSink interface {
	// Publish sends the event or returns why it could not. An error wrapping ErrUnroutableEvent
	// means no retry can ever work; the relay drops that event instead of retrying it.
	Publish(ctx context.Context, event OutcomeEvent) error
}

// ErrUnroutableEvent is wrapped by a sink's error for an event it can never publish, such as one
// whose application is not a valid subject token.
type unroutableError struct{}

func (unroutableError) Error() string {
	return "notifier: the event cannot be routed"
}

func (unroutableError) IsPermanent() bool {
	return true
}

var ErrUnroutableEvent = unroutableError{}

// RelayPass is what one relay pass did, for metrics.
type RelayPass struct {
	// Backlog is what remained unpublished after the pass.
	Backlog EventBacklog
	// Published and Failed count the events the pass sent and the sends that failed.
	Published int
	Failed    int
	// Parked counts the events this pass gave up on for now: ones the sink reported
	// as permanently unpublishable, after three tries.
	Parked int
	// Skipped counts the events the sink said it can never publish; they are dropped from the
	// outbox with an error log instead of blocking the lane.
	Skipped int
}

// EventRelayConfig tunes an EventRelay. The zero value is usable.
type EventRelayConfig struct {
	// Logger receives failures, never an event's contents. Nil means slog.Default().
	Logger *slog.Logger
	// Now supplies the clock; nil means time.Now.
	Now func() time.Time
	// Rand returns a uniform value in [0, 1); nil means math/rand/v2. It drives
	// the retry jitter, so a test can pin the delay.
	Rand func() float64
	// OnPass, when set, is called after every pass (metrics).
	OnPass func(RelayPass)
	// Batch is how many events one pass claims; zero means 100.
	Batch int
	// Lease hides a claimed event from other relays; zero means one minute.
	Lease time.Duration
	// Retention is how long published events are kept; zero means 7 days.
	Retention time.Duration
	// PruneEvery is how often the purge runs; zero means hourly.
	PruneEvery time.Duration
}

// EventRelay publishes the events the stores recorded, oldest first, and purges
// the published ones. It is the outbox publisher of the event-driven pattern:
// at-least-once, with the sink deduplicating on the event id. The loop, backoff,
// parking and pruning are go.ralvarez.dev/outbox's Relay; this type adapts the
// notifier's typed events and ports to it.
type EventRelay struct {
	store *kitStore
	sink  *kitSink
	cfg   EventRelayConfig
	// lastSkipped is the Skipped count of the pass OnPass last saw, for Pass.
	lastSkipped atomic.Int64
}

// NewEventRelay returns a relay over the outbox and sink.
func NewEventRelay(eventOutbox EventOutbox, sink EventSink, cfg EventRelayConfig) *EventRelay {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	return &EventRelay{store: &kitStore{EventOutbox: eventOutbox}, sink: &kitSink{sink: sink, logger: cfg.Logger}, cfg: cfg}
}

// build returns the kit relay passing every interval (zero means its default).
func (r *EventRelay) build(interval time.Duration) *outbox.Relay {
	return outbox.NewRelay(r.store, r.sink, outbox.RelayConfig{ //nolint:exhaustruct // defaults for the rest
		Logger:     r.cfg.Logger,
		Now:        r.cfg.Now,
		Rand:       r.cfg.Rand,
		Interval:   interval,
		Batch:      r.cfg.Batch,
		Lease:      r.cfg.Lease,
		Retention:  r.cfg.Retention,
		PruneEvery: r.cfg.PruneEvery,
		OnPass:     r.observe,
	})
}

// observe converts the kit's pass to the notifier's and hands it to OnPass.
func (r *EventRelay) observe(pass outbox.RelayPass) {
	skipped := int(r.sink.skipped.Swap(0))
	r.lastSkipped.Store(int64(skipped))
	if r.cfg.OnPass == nil {
		return
	}
	r.cfg.OnPass(RelayPass{
		Backlog:   EventBacklog{Oldest: pass.Backlog.Oldest, Unpublished: pass.Backlog.Unpublished, Failed: pass.Backlog.Parked},
		Published: pass.Published - skipped,
		Failed:    pass.Failed,
		Parked:    pass.Parked,
		Skipped:   skipped,
	})
}

// Pass claims one batch and publishes it in order. It stops at the first failed
// publish and leaves the rest of the batch to be retried, so a delivery's later
// event never overtakes an earlier one. It returns how many events it published.
func (r *EventRelay) Pass(ctx context.Context) (int, error) {
	pass, err := r.build(0).Pass(ctx)
	if err != nil {
		return 0, fmt.Errorf("notifier: %w", err)
	}

	return pass.Published - int(r.lastSkipped.Load()), nil
}

// Prune deletes published events past the retention window, a batch at a time.
func (r *EventRelay) Prune(ctx context.Context) (int, error) {
	removed, err := r.build(0).Prune(ctx)
	if err != nil {
		return removed, fmt.Errorf("notifier: %w", err)
	}

	return removed, nil
}

// Run publishes every interval and purges on its own schedule until ctx ends. A
// full batch is followed straight away by another pass, so a backlog drains
// without waiting out the interval.
func (r *EventRelay) Run(ctx context.Context, interval time.Duration) {
	if err := r.build(interval).Run(ctx); err != nil {
		r.cfg.Logger.ErrorContext(ctx, "event relay stopped", "error", err)
	}
}

// eventPayload is the part of an OutcomeEvent the kit carries as the opaque
// payload: everything but what the kit models itself (id, kind, aggregate, time, tries).
type eventPayload struct {
	Application    string  `json:"application"`
	Channel        Channel `json:"channel"`
	IdempotencyKey string  `json:"idempotency_key"`
	Reason         string  `json:"reason"`
	OperatorID     string  `json:"operator_id"`
	Attempts       int     `json:"attempts"`
}

// toKit maps an event onto the kit's.
func toKit(event OutcomeEvent) (outbox.Event, error) {
	payload, err := json.Marshal(eventPayload{
		Application: event.Application, Channel: event.Channel, IdempotencyKey: event.IdempotencyKey,
		Reason: event.Reason, OperatorID: event.OperatorID, Attempts: event.Attempts,
	})
	if err != nil {
		return outbox.Event{}, fmt.Errorf("notifier: encode event payload: %w", err)
	}

	return outbox.Event{
		OccurredAt: event.OccurredAt, ID: event.ID, Type: string(event.Kind), AggregateID: event.AggregateID,
		Payload: payload, Tries: event.Tries,
	}, nil
}

// fromKit maps the kit's event back.
func fromKit(event outbox.Event) (OutcomeEvent, error) {
	var payload eventPayload
	if err := json.Unmarshal(event.Payload, &payload); err != nil {
		return OutcomeEvent{}, fmt.Errorf("notifier: decode event payload: %w", err)
	}

	return OutcomeEvent{
		OccurredAt: event.OccurredAt, ID: event.ID, Kind: EventKind(event.Type), AggregateID: event.AggregateID,
		Application: payload.Application, Channel: payload.Channel, IdempotencyKey: payload.IdempotencyKey,
		Reason: payload.Reason, OperatorID: payload.OperatorID, Attempts: payload.Attempts, Tries: event.Tries,
	}, nil
}

// kitStore is an EventOutbox seen as the kit's outbox.Store. Events are written by
// the stores in the change's own transaction, so only the relay's half is adapted.
type kitStore struct {
	EventOutbox
}

var _ outbox.Store = (*kitStore)(nil)

// Claim implements outbox.Store.
func (s *kitStore) Claim(ctx context.Context, now time.Time, limit int, lease time.Duration) ([]outbox.Event, error) {
	events, err := s.ClaimEvents(ctx, now, limit, lease)
	if err != nil {
		return nil, err
	}
	out := make([]outbox.Event, 0, len(events))
	for _, event := range events {
		mapped, mapErr := toKit(event)
		if mapErr != nil {
			return nil, mapErr
		}
		out = append(out, mapped)
	}

	return out, nil
}

// MarkPublished implements outbox.Store.
func (s *kitStore) MarkPublished(ctx context.Context, id string, now time.Time) error {
	return s.MarkEventPublished(ctx, id, now)
}

// Reschedule implements outbox.Store.
func (s *kitStore) Reschedule(ctx context.Context, id string, next time.Time) error {
	return s.RescheduleEvent(ctx, id, next)
}

// Park implements outbox.Store.
func (s *kitStore) Park(ctx context.Context, id string, at time.Time, reason string) error {
	return s.ParkEvent(ctx, id, at, reason)
}

// Parked implements outbox.Store.
func (s *kitStore) Parked(ctx context.Context, limit int) ([]outbox.ParkedEvent, error) {
	failed, err := s.FailedEvents(ctx, limit)
	if err != nil {
		return nil, err
	}
	out := make([]outbox.ParkedEvent, 0, len(failed))
	for _, f := range failed {
		out = append(out, outbox.ParkedEvent{
			ParkedAt: f.FailedAt, Reason: f.FailureReason,
			OccurredAt: f.OccurredAt, ID: f.ID, Type: string(f.Kind), AggregateID: f.AggregateID, Tries: f.Tries,
		})
	}

	return out, nil
}

// RetryParked implements outbox.Store.
func (s *kitStore) RetryParked(ctx context.Context, id string, now time.Time) (bool, error) {
	return s.RetryFailedEvent(ctx, id, now)
}

// Backlog implements outbox.Store.
func (s *kitStore) Backlog(ctx context.Context) (outbox.Backlog, error) {
	backlog, err := s.EventBacklog(ctx)
	if err != nil {
		return outbox.Backlog{}, err
	}

	return outbox.Backlog{Oldest: backlog.Oldest, Unpublished: backlog.Unpublished, Parked: backlog.Failed}, nil
}

// Prune implements outbox.Store.
func (s *kitStore) Prune(ctx context.Context, before time.Time, limit int) (int, error) {
	return s.PruneEvents(ctx, before, limit)
}

// kitSink is an EventSink seen as the kit's outbox.Sink.
type kitSink struct {
	sink    EventSink
	logger  *slog.Logger
	skipped atomic.Int64
}

var _ outbox.Sink = (*kitSink)(nil)

// Publish implements outbox.Sink. An event the sink says can never be routed is
// dropped, counted as skipped: one such event would otherwise sit parked for good and
// hold back the rest of its delivery.
func (k *kitSink) Publish(ctx context.Context, event outbox.Event) error {
	outcome, err := fromKit(event)
	if err != nil {
		return outbox.Permanent(err)
	}
	err = k.sink.Publish(ctx, outcome)
	if errors.Is(err, ErrUnroutableEvent) {
		k.logger.ErrorContext(ctx, "event dropped: it cannot be routed", "kind", outcome.Kind, "error", err)
		k.skipped.Add(1)

		return nil
	}

	return err
}
