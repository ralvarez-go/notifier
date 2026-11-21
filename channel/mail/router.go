// Package mail is the notifier's email channel adapter: it routes a send to the
// application's configured sender over ralvarezdev/email, so each application
// sends from its own address.
package mail

import (
	"context"
	"fmt"
	"maps"
	"net/mail"
	"strings"
	"sync"

	"go.ralva.dev/lib/email"

	"go.ralva.dev/notifier"
)

// Sender is one application's outbound mailer and the address it sends from.
type Sender struct {
	Mailer  email.Mailer
	ReplyTo *email.Address
	From    email.Address
}

// Overrides says which sender settings an operator saved in the console. They replace the
// application's From and ReplyTo as a whole; the mailer stays the configured one.
type Overrides interface {
	// Sender returns the application's saved sender settings, if it has any.
	Sender(application string) (notifier.SenderSettings, bool)
}

// Registry says which applications an operator registered. A registered application with saved
// sender settings sends through the service's relay without an apps file entry; an archived one
// does not send at all, whatever the file says.
type Registry interface {
	// Registered reports whether the application is registered and not archived.
	Registered(application string) bool
	// Archived reports whether the application is registered and archived.
	Archived(application string) bool
}

// Router implements notifier.EmailSender over per-application senders.
type Router struct {
	overrides Overrides
	registry  Registry
	relay     email.Mailer
	relayFor  func(from email.Address) (email.Mailer, error)
	senders   map[string]Sender
	relayMu   sync.Mutex
}

// Router implements notifier.EmailSender.
var _ notifier.EmailSender = (*Router)(nil)

// NewRouter returns a router over the senders, keyed by application.
func NewRouter(senders map[string]Sender) *Router {
	copied := make(map[string]Sender, len(senders))
	maps.Copy(copied, senders)

	return &Router{senders: copied}
}

// WithOverrides makes the router prefer the saved sender settings over the configured ones.
func (r *Router) WithOverrides(overrides Overrides) *Router {
	r.overrides = overrides

	return r
}

// WithRegistry lets the router send for registered applications that have no apps file entry,
// from their saved sender settings, and refuse archived ones. newRelay builds the service's relay
// the first time one is needed; it is shared by every such application.
func (r *Router) WithRegistry(registry Registry, newRelay func(from email.Address) (email.Mailer, error)) *Router {
	r.registry, r.relayFor = registry, newRelay

	return r
}

// sharedRelay returns the relay, building it from the first sender that needs it.
func (r *Router) sharedRelay(from email.Address) (email.Mailer, error) {
	r.relayMu.Lock()
	defer r.relayMu.Unlock()
	if r.relay != nil {
		return r.relay, nil
	}
	relay, err := r.relayFor(from)
	if err != nil {
		return nil, fmt.Errorf("mail: relay: %w", err)
	}
	r.relay = relay

	return relay, nil
}

// senderFor is the application's sender: the configured one, or the registered one built from its
// saved settings over the shared relay.
func (r *Router) senderFor(application string) (Sender, error) {
	if r.registry != nil && r.registry.Archived(application) {
		return Sender{}, notifier.Permanent(fmt.Errorf("%w: %q is archived", notifier.ErrNoSender, application))
	}
	if sender, ok := r.senders[application]; ok {
		return r.effective(application, sender), nil
	}
	if r.registry != nil && r.relayFor != nil && r.overrides != nil && r.registry.Registered(application) {
		if saved, ok := r.overrides.Sender(application); ok {
			if from, err := email.NewAddress(saved.From, saved.FromName); err == nil {
				relay, relayErr := r.sharedRelay(from)
				if relayErr != nil {
					return Sender{}, relayErr
				}
				sender := Sender{Mailer: relay, From: from}
				if saved.ReplyTo != "" {
					if replyTo, replyErr := email.NewAddress(saved.ReplyTo, ""); replyErr == nil {
						sender.ReplyTo = &replyTo
					}
				}

				return sender, nil
			}
		}
	}

	return Sender{}, notifier.Permanent(fmt.Errorf("%w: %q has no email sender", notifier.ErrNoSender, application))
}

// effective is the sender to use now: the configured one with its From and ReplyTo replaced by
// the saved settings, when they exist and parse. Unparseable saved settings are ignored, so mail
// keeps going out from the configured address.
func (r *Router) effective(application string, sender Sender) Sender {
	if r.overrides == nil {
		return sender
	}
	saved, ok := r.overrides.Sender(application)
	if !ok {
		return sender
	}
	from, err := email.NewAddress(saved.From, saved.FromName)
	if err != nil {
		return sender
	}
	sender.From, sender.ReplyTo = from, nil
	if saved.ReplyTo != "" {
		if replyTo, replyErr := email.NewAddress(saved.ReplyTo, ""); replyErr == nil {
			sender.ReplyTo = &replyTo
		}
	}

	return sender
}

// SendEmail delivers the message through the application's sender. An
// application with no sender, or a recipient that is not an address, is a
// permanent failure: no retry can fix either.
func (r *Router) SendEmail(ctx context.Context, application string, message notifier.EmailMessage) error {
	sender, err := r.senderFor(application)
	if err != nil {
		return err
	}

	to, err := email.NewAddress(message.Recipient, "")
	if err != nil {
		return notifier.Permanent(fmt.Errorf("mail: recipient: %w", err))
	}

	out := email.Message{ //nolint:exhaustruct // HTML, CC and BCC stay unset
		From:      sender.From,
		ReplyTo:   sender.ReplyTo,
		To:        []email.Address{to},
		Subject:   message.Subject,
		Text:      message.Body,
		MessageID: messageID(message.DeliveryID, sender.From),
	}

	if err := sender.Mailer.Send(ctx, out); err != nil {
		return fmt.Errorf("mail: send: %w", err)
	}

	return nil
}

// messageID derives a stable Message-ID from the delivery id, so every attempt
// of one send carries the same one. It is empty (adapter-generated) when the
// delivery id or the From domain is unknown.
func messageID(deliveryID string, from email.Address) string {
	parsed, err := mail.ParseAddress(from.String())
	if err != nil {
		return ""
	}
	_, domain, ok := strings.Cut(parsed.Address, "@")
	if deliveryID == "" || !ok || domain == "" {
		return ""
	}

	return "<" + deliveryID + "@" + domain + ">"
}
