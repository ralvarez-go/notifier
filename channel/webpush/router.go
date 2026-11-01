// Package webpush is the notifier's web push channel adapter: it routes a send
// to the application's VAPID sender over ralvarezdev/webpush, so each
// application pushes under its own VAPID identity.
package webpush

import (
	"context"
	"errors"
	"fmt"
	"maps"

	"go.ralvarez.dev/webpush"

	"go.ralvarez.dev/notifier"
)

// Router implements notifier.PushSender over per-application VAPID senders.
type Router struct {
	senders map[string]webpush.Sender
}

// Router implements notifier.PushSender.
var _ notifier.PushSender = (*Router)(nil)

// NewRouter returns a router over the senders, keyed by application.
func NewRouter(senders map[string]webpush.Sender) *Router {
	copied := make(map[string]webpush.Sender, len(senders))
	maps.Copy(copied, senders)

	return &Router{senders: copied}
}

// SendPush delivers the message through the application's sender. An
// application with no sender is a permanent failure; the sender's own errors
// already report IsPermanent, so a gone subscription is not retried.
func (r *Router) SendPush(ctx context.Context, application string, message notifier.PushMessage) error {
	sender, ok := r.senders[application]
	if !ok {
		return notifier.Permanent(fmt.Errorf("%w: %q has no push sender", notifier.ErrNoSender, application))
	}

	err := sender.Send(ctx,
		webpush.Subscription{ //nolint:exhaustruct // only the endpoint and keys address a send
			Endpoint: message.Recipient, Auth: message.Auth, P256dh: message.P256dh,
		},
		webpush.Notification{Title: message.Title, Body: message.Body, URL: message.URL},
	)
	if err != nil {
		// A subscription the push service reports gone is never retried, and
		// the owning application is told so it can drop the device.
		if errors.Is(err, webpush.ErrSubscriptionGone) {
			return notifier.Gone(fmt.Errorf("webpush: send: %w", err))
		}

		return fmt.Errorf("webpush: send: %w", err)
	}

	return nil
}
