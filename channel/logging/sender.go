// Package logging is a notifier channel adapter that logs instead of
// delivering. It is the development fallback when no applications file is
// configured; it never runs in production.
package logging

import (
	"context"
	"log/slog"

	"go.ralvarez.dev/notifier"
)

// Sender logs each message it is asked to deliver and reports success.
type Sender struct {
	logger *slog.Logger
}

// NewSender returns a sender that logs to logger (nil means slog.Default()).
func NewSender(logger *slog.Logger) *Sender {
	if logger == nil {
		logger = slog.Default()
	}

	return &Sender{logger: logger}
}

// Sender implements both channel ports.
var (
	_ notifier.EmailSender = (*Sender)(nil)
	_ notifier.PushSender  = (*Sender)(nil)
)

// SendEmail logs an email delivery.
func (s *Sender) SendEmail(ctx context.Context, application string, message notifier.EmailMessage) error {
	s.logger.InfoContext(ctx, "email delivery",
		"application", application,
		"subject", message.Subject,
	)

	return nil
}

// SendPush logs a web push delivery.
func (s *Sender) SendPush(ctx context.Context, application string, message notifier.PushMessage) error {
	s.logger.InfoContext(ctx, "push delivery",
		"application", application,
		"title", message.Title,
	)

	return nil
}
