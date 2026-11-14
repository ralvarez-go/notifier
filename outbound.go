package notifier

import (
	"errors"

	"go.ralva.dev/lib/outbox"
)

// Payload is the content of one queued send, stored with its outbox job so the
// worker can deliver it without the original request.
type Payload struct {
	Channel   Channel `json:"channel"`
	Recipient string  `json:"recipient"`
	Subject   string  `json:"subject,omitempty"`
	Body      string  `json:"body,omitempty"`
	Title     string  `json:"title,omitempty"`
	URL       string  `json:"url,omitempty"`
	P256dh    string  `json:"p256dh,omitempty"`
	Auth      string  `json:"auth,omitempty"`
}

// Job is one claimed outbox entry: the delivery to settle, what to send and how
// many attempts have already been made.
type Job struct {
	Payload  Payload
	Delivery Delivery
	// Token is the claim's lease token, the capability Outbox.Acquire checks. It
	// is empty on a job already acquired.
	Token    string
	Attempts int
}

// Permanent wraps err so the worker does not retry it. It is outbox.Permanent, kept
// here so the channels and sinks keep one notifier-named entry point.
func Permanent(err error) error {
	return outbox.Permanent(err)
}

// ErrRecipientGone marks a permanent failure because the recipient no longer
// exists (a push subscription the push service reports gone). The application
// that owns the subscription reads it back as the failure reason
// "recipient_gone" and deletes the recipient.
var ErrRecipientGone = errors.New("notifier: recipient is gone")

// Gone wraps err as a permanent failure with the "recipient_gone" reason.
func Gone(err error) error {
	return Permanent(errors.Join(ErrRecipientGone, err))
}

// ErrNoSender is returned (permanently) when no channel is configured for an
// application.
var ErrNoSender = errors.New("notifier: no sender configured for the application")

// failureReason maps a failed attempt onto a short, payload-free reason.
func failureReason(err error, exhausted bool) string {
	switch {
	case errors.Is(err, ErrRecipientGone):
		return "recipient_gone"
	case errors.Is(err, ErrNoSender):
		return "no_sender_configured"
	case outbox.IsPermanent(err):
		return "rejected_by_channel"
	case exhausted:
		return "retries_exhausted"
	default:
		return "delivery_error"
	}
}
