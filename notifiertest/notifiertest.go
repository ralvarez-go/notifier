// Package notifiertest is test support for code that sends through the notifier: a Service,
// Worker and dispatcher wired over the in-memory store with recording senders, so a consumer's
// tests need no database and no running service. Production code must not import it.
package notifiertest

import (
	"context"
	"sync"
	"time"

	"go.ralvarez.dev/notifier"
	"go.ralvarez.dev/notifier/memory"
)

// Harness is a notifier over the in-memory store.
type Harness struct {
	// Service is what the code under test calls: SendEmail, SendPush, GetDelivery.
	Service *notifier.Service
	// Repo is the in-memory store behind it, for assertions the Service does not expose.
	Repo *memory.Repository
	// Email and Push record what the worker delivered.
	Email *Email
	Push  *Push

	poll *notifier.PollDispatcher
	work *notifier.Worker
}

// New returns a harness whose worker retries without waiting: a transient failure leaves the
// delivery queued for the next Deliver once its backoff elapses, which the clock does not, so
// tests of retry timing belong in the notifier's own suite.
func New() *Harness {
	repo := memory.NewRepository()
	email, push := &Email{}, &Push{}
	worker := notifier.NewWorker(repo, email, push, notifier.WorkerConfig{})
	poll := notifier.NewPollDispatcher(repo, notifier.PollConfig{Interval: time.Hour})

	return &Harness{Service: notifier.NewService(repo), Repo: repo, Email: email, Push: push, poll: poll, work: worker}
}

// Deliver makes one dispatcher pass: it sends every delivery that is due and returns how many
// jobs it handled.
func (h *Harness) Deliver(ctx context.Context) (int, error) {
	return h.poll.RunOnce(ctx, h.work.Handle)
}

// Email records the emails the worker sends. It implements notifier.EmailSender.
type Email struct {
	err  error
	sent []notifier.EmailMessage
	mu   sync.Mutex
}

// SendEmail records the message, or returns the error set with FailWith.
func (e *Email) SendEmail(_ context.Context, _ string, message notifier.EmailMessage) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.err != nil {
		return e.err
	}
	e.sent = append(e.sent, message)

	return nil
}

// Sent returns the emails delivered so far, oldest first.
func (e *Email) Sent() []notifier.EmailMessage {
	e.mu.Lock()
	defer e.mu.Unlock()

	return append([]notifier.EmailMessage(nil), e.sent...)
}

// FailWith makes every following send return err; nil restores success. Wrap err with
// notifier.Permanent to fail the delivery at once.
func (e *Email) FailWith(err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.err = err
}

// Push records the web push messages the worker sends. It implements notifier.PushSender.
type Push struct {
	err  error
	sent []notifier.PushMessage
	mu   sync.Mutex
}

// SendPush records the message, or returns the error set with FailWith.
func (p *Push) SendPush(_ context.Context, _ string, message notifier.PushMessage) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return p.err
	}
	p.sent = append(p.sent, message)

	return nil
}

// Sent returns the pushes delivered so far, oldest first.
func (p *Push) Sent() []notifier.PushMessage {
	p.mu.Lock()
	defer p.mu.Unlock()

	return append([]notifier.PushMessage(nil), p.sent...)
}

// FailWith makes every following send return err; nil restores success.
func (p *Push) FailWith(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.err = err
}
