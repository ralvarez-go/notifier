// Package notifier holds the notifier service's domain: the delivery model,
// the persistence and channel ports, and the use-case service every transport
// drives. It does delivery only; deciding whether to notify is the owning
// application's job.
package notifier

import (
	"errors"
	"time"
)

// ErrInvalidCursor reports a pagination cursor that was not issued by this
// service.
var ErrInvalidCursor = errors.New("invalid cursor")

// Channel is a delivery channel.
type Channel string

const (
	// ChannelEmail delivers over SMTP.
	ChannelEmail Channel = "email"
	// ChannelPush delivers a web push message.
	ChannelPush Channel = "push"
)

// Valid reports whether c is a known channel.
func (c Channel) Valid() bool {
	return c == ChannelEmail || c == ChannelPush
}

// Status is a delivery's outcome.
type Status string

const (
	// StatusQueued means the send is accepted and waiting for, or being retried
	// by, the delivery worker.
	StatusQueued Status = "queued"
	// StatusSent means the channel accepted the message.
	StatusSent Status = "sent"
	// StatusFailed means the channel rejected it permanently, or retries ran out.
	StatusFailed Status = "failed"
)

// Valid reports whether s is a known status.
func (s Status) Valid() bool {
	return s == StatusQueued || s == StatusSent || s == StatusFailed
}

// Delivery records one attempted send.
type Delivery struct {
	// CreatedAt is when the delivery was recorded, in UTC.
	CreatedAt time.Time
	// NextAttemptAt is when the pending job is next due; zero when it is finished.
	// Only the operator listing fills it, and Attempts with it.
	NextAttemptAt time.Time
	// DiscardedAt is when an operator dismissed this failed delivery from the
	// dead-letter list; zero when it was not.
	DiscardedAt time.Time
	// ID is the server-assigned identifier.
	ID string
	// Application is the application the send belongs to.
	Application string
	// Channel is the channel used.
	Channel Channel
	// Recipient is the email address or push endpoint.
	Recipient string
	// Status is the outcome.
	Status Status
	// IdempotencyKey is the caller-supplied key, echoed for correlation.
	IdempotencyKey string
	// FailureReason is a short classification of why a delivery failed; empty
	// unless Status is StatusFailed. It never carries a provider payload.
	FailureReason string
	// Attempts is the number of send attempts made; filled by the operator listing.
	Attempts int
}

// EmailMessage is one email to deliver.
type EmailMessage struct {
	// DeliveryID is the delivery this send settles. Adapters use it to give
	// every attempt of one send the same Message-ID, so a receiver can drop the
	// duplicate an ambiguous failure then retry may cause.
	DeliveryID string
	// Recipient is the email address.
	Recipient string
	// Subject is the subject line.
	Subject string
	// Body is the plain-text body.
	Body string
}

// PushMessage is one web push message to deliver.
type PushMessage struct {
	// DeliveryID is the delivery this send settles.
	DeliveryID string
	// Recipient is the push subscription endpoint.
	Recipient string
	// Title is the notification title.
	Title string
	// Body is the notification body.
	Body string
	// URL is the optional address the notification opens.
	URL string
	// P256dh is the subscription's public key (base64url).
	P256dh string
	// Auth is the subscription's auth secret (base64url).
	Auth string
}

// Page is a cursor-paginated request for a list of deliveries.
type Page struct {
	// Cursor is the opaque forward cursor; empty means from the beginning.
	Cursor string
	// Size is the maximum number of deliveries to return.
	Size int
}

// ListFilter narrows a listing. A zero field matches everything.
type ListFilter struct {
	// Status keeps only deliveries in this status.
	Status Status
	// Channel keeps only deliveries over this channel.
	Channel Channel
	// FailureReason keeps only deliveries that failed for this reason.
	FailureReason string
}

// PageResult is one page of deliveries plus the cursor to the next page.
type PageResult struct {
	// Deliveries are the deliveries on this page, ordered by id.
	Deliveries []Delivery
	// NextCursor is the cursor for the next page; empty on the last page.
	NextCursor string
}
