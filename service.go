package notifier

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"

	"go.ralva.dev/lib/errkind"
)

const (
	// defaultPageSize is used when a request asks for no size.
	defaultPageSize = 50
	// maxPageSize caps a requested page size.
	maxPageSize = 200
)

// Service orchestrates delivery use cases. It is the Go port behind every
// transport adapter.
type Service struct {
	deliveries Repository
}

// NewService wires the delivery repository. Sending is the Worker's job.
func NewService(deliveries Repository) *Service {
	return &Service{deliveries: deliveries}
}

// SendEmail accepts one email for delivery. It is idempotent on (application,
// idempotency key): a repeat key returns the first delivery without queueing
// again. The send itself happens in the worker, so a down channel never blocks
// the caller.
func (s *Service) SendEmail(
	ctx context.Context, application, idempotencyKey string, message EmailMessage,
) (Delivery, error) {
	if err := validate(application, idempotencyKey, message.Recipient); err != nil {
		return Delivery{}, err
	}

	return s.enqueue(ctx, application, idempotencyKey, ChannelEmail, message.Recipient, Payload{
		Channel: ChannelEmail, Recipient: message.Recipient, Subject: message.Subject, Body: message.Body,
	})
}

// SendPush accepts one web push message for delivery, with the same
// idempotency and queueing as SendEmail.
func (s *Service) SendPush(
	ctx context.Context, application, idempotencyKey string, message PushMessage,
) (Delivery, error) {
	if err := validate(application, idempotencyKey, message.Recipient); err != nil {
		return Delivery{}, err
	}

	return s.enqueue(ctx, application, idempotencyKey, ChannelPush, message.Recipient, Payload{
		Channel: ChannelPush, Recipient: message.Recipient, Title: message.Title, Body: message.Body,
		URL: message.URL, P256dh: message.P256dh, Auth: message.Auth,
	})
}

// enqueue returns the existing delivery for the key, or stores a new queued
// one. Two racing sends with one key resolve to one delivery: the loser's
// conflict is answered with the winner's record.
func (s *Service) enqueue(
	ctx context.Context, application, idempotencyKey string, channel Channel, recipient string, payload Payload,
) (Delivery, error) {
	if existing, ok, err := s.deliveries.FindByKey(ctx, application, idempotencyKey); err != nil {
		return Delivery{}, err
	} else if ok {
		return existing, nil
	}

	id, err := uuid.NewV7()
	if err != nil {
		return Delivery{}, fmt.Errorf("notifier: new delivery id: %w", err)
	}

	delivery, err := s.deliveries.Enqueue(ctx, Delivery{
		ID:             id.String(),
		Application:    application,
		Channel:        channel,
		Recipient:      recipient,
		Status:         StatusQueued,
		IdempotencyKey: idempotencyKey,
		CreatedAt:      time.Now().UTC(),
	}, payload)
	if err != nil {
		if typed, isTyped := errors.AsType[*errkind.Error](err); isTyped && typed.Kind == errkind.KindConflict {
			if existing, ok, findErr := s.deliveries.FindByKey(ctx, application, idempotencyKey); findErr == nil && ok {
				return existing, nil
			}
		}

		return Delivery{}, err
	}

	return delivery, nil
}

// GetDelivery returns the application's delivery with the given id.
func (s *Service) GetDelivery(ctx context.Context, application, id string) (Delivery, error) {
	if strings.TrimSpace(application) == "" {
		return Delivery{}, errkind.New(errkind.KindInvalid, errors.New("application is required"))
	}

	return s.deliveries.Get(ctx, application, id)
}

// ListDeliveries returns one page of the application's deliveries, applying
// the default and maximum page size.
func (s *Service) ListDeliveries(
	ctx context.Context, application string, filter ListFilter, page Page,
) (PageResult, error) {
	if strings.TrimSpace(application) == "" {
		return PageResult{}, errkind.New(errkind.KindInvalid, errors.New("application is required"))
	}

	return s.deliveries.List(ctx, application, filter, clampPage(page))
}

// validate checks the common send fields.
func validate(application, idempotencyKey, recipient string) error {
	if strings.TrimSpace(application) == "" {
		return errkind.New(errkind.KindInvalid, errors.New("application is required"))
	}
	if strings.TrimSpace(idempotencyKey) == "" {
		return errkind.New(errkind.KindInvalid, errors.New("idempotency key is required"))
	}
	if strings.TrimSpace(recipient) == "" {
		return errkind.New(errkind.KindInvalid, errors.New("recipient is required"))
	}

	return nil
}
