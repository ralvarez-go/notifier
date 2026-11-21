// Package webpush is the notifier's web push channel adapter: it routes a send
// to the application's VAPID sender over ralvarezdev/webpush, so each
// application pushes under its own VAPID identity.
package webpush

import (
	"context"
	"errors"
	"fmt"
	"maps"

	"go.ralva.dev/lib/webpush"

	"go.ralva.dev/notifier"
)

// Registry resolves the push sender of a registered application that has no apps file entry, and
// says which applications are archived. Its senders are built from the application's saved push
// settings, so a change reaches a send without a restart.
type Registry interface {
	// PushSender returns the registered application's sender, if it has push and is not archived.
	PushSender(application string) (webpush.Sender, bool)
	// Archived reports whether the application is registered and archived.
	Archived(application string) bool
}

// Router implements notifier.PushSender over per-application VAPID senders.
type Router struct {
	registry Registry
	senders  map[string]webpush.Sender
}

// Router implements notifier.PushSender.
var _ notifier.PushSender = (*Router)(nil)

// NewRouter returns a router over the senders, keyed by application.
func NewRouter(senders map[string]webpush.Sender) *Router {
	copied := make(map[string]webpush.Sender, len(senders))
	maps.Copy(copied, senders)

	return &Router{senders: copied}
}

// WithRegistry lets the router send for registered applications that have no apps file entry, and
// refuse archived ones.
func (r *Router) WithRegistry(registry Registry) *Router {
	r.registry = registry

	return r
}

// senderFor is the application's sender: the configured one, or the registered one.
func (r *Router) senderFor(application string) (webpush.Sender, bool) {
	if r.registry != nil && r.registry.Archived(application) {
		return nil, false
	}
	if sender, ok := r.senders[application]; ok {
		return sender, true
	}
	if r.registry != nil {
		return r.registry.PushSender(application)
	}

	return nil, false
}

// SendPush delivers the message through the application's sender. An
// application with no sender is a permanent failure; the sender's own errors
// already report IsPermanent, so a gone subscription is not retried.
func (r *Router) SendPush(ctx context.Context, application string, message notifier.PushMessage) error {
	sender, ok := r.senderFor(application)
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
