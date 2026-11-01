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

	"go.ralvarez.dev/email"

	"go.ralvarez.dev/notifier"
)

// Sender is one application's outbound mailer and the address it sends from.
type Sender struct {
	Mailer  email.Mailer
	From    email.Address
	ReplyTo *email.Address
}

// Overrides says which sender settings an operator saved in the console. They replace the
// application's From and ReplyTo as a whole; the mailer stays the configured one.
type Overrides interface {
	// Sender returns the application's saved sender settings, if it has any.
	Sender(application string) (notifier.SenderSettings, bool)
}

// Router implements notifier.EmailSender over per-application senders.
type Router struct {
	overrides Overrides
	senders   map[string]Sender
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
	sender, ok := r.senders[application]
	if !ok {
		return notifier.Permanent(fmt.Errorf("%w: %q has no email sender", notifier.ErrNoSender, application))
	}
	sender = r.effective(application, sender)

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
