package notifier

import (
	"context"
	"net/mail"
	"net/url"
	"strings"

	"github.com/google/uuid"
)

// Test-send content. It is marked so a recipient never mistakes it for a real
// notification.
const (
	testSubject = "[TEST] Notifier console test message"
	testBody    = "This is a test message sent from the notifier operator console. " +
		"It is not a real notification and needs no action."
	testPushTitle = "[TEST] Notifier console"
	testPushBody  = "Test message from the operator console. No action needed."
)

// TestSender queues the test message as a normal delivery. *Service satisfies it.
type TestSender interface {
	SendEmail(ctx context.Context, application, idempotencyKey string, message EmailMessage) (Delivery, error)
	SendPush(ctx context.Context, application, idempotencyKey string, message PushMessage) (Delivery, error)
}

// TestSendRequest is an operator's test message.
type TestSendRequest struct {
	Application string
	Channel     Channel
	// Recipient is the email address or push endpoint.
	Recipient string
	// P256dh and Auth are the push subscription's keys; push only.
	P256dh string
	Auth   string
}

// TestSend queues a clearly marked test message through the application's channel
// as a normal delivery (so it is queued, retried and counted like any other), with
// the idempotency key console-test-<uuid>.
func (c *Console) TestSend(ctx context.Context, operator string, request TestSendRequest) (Delivery, error) {
	if strings.TrimSpace(operator) == "" {
		return Delivery{}, invalid("operator is required")
	}
	info, err := c.app(request.Application)
	if err != nil {
		return Delivery{}, err
	}
	key := "console-test-" + uuid.NewString()

	var delivery Delivery
	switch request.Channel {
	case ChannelEmail:
		if info.Email == nil {
			return Delivery{}, invalid("application has no email channel")
		}
		if _, parseErr := mail.ParseAddress(request.Recipient); parseErr != nil {
			return Delivery{}, invalid("recipient is not an email address")
		}
		delivery, err = c.cfg.Sender.SendEmail(ctx, request.Application, key, EmailMessage{
			Recipient: request.Recipient, Subject: testSubject, Body: testBody,
		})
	case ChannelPush:
		if info.Push == nil {
			return Delivery{}, invalid("application has no push channel")
		}
		if endpoint, parseErr := url.Parse(request.Recipient); parseErr != nil || endpoint.Scheme != "https" {
			return Delivery{}, invalid("recipient is not an https push endpoint")
		}
		if request.P256dh == "" || request.Auth == "" {
			return Delivery{}, invalid("push test needs the subscription keys")
		}
		delivery, err = c.cfg.Sender.SendPush(ctx, request.Application, key, PushMessage{
			Recipient: request.Recipient, Title: testPushTitle, Body: testPushBody,
			P256dh: request.P256dh, Auth: request.Auth,
		})
	default:
		return Delivery{}, invalid("channel must be email or push")
	}
	if err != nil {
		return Delivery{}, err
	}
	c.audit(ctx, "test_send", operator, "application", request.Application, "channel", request.Channel, "delivery", delivery.ID)

	return delivery, nil
}
