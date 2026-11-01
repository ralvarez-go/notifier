package notifiertest_test

import (
	"errors"
	"testing"

	"go.ralvarez.dev/notifier"
	"go.ralvarez.dev/notifier/notifiertest"
)

func TestSendIsDeliveredByTheNextPassAndRecorded(t *testing.T) {
	t.Parallel()

	h := notifiertest.New()
	d, err := h.Service.SendEmail(t.Context(), "app", "welcome:1", notifier.EmailMessage{Recipient: "a@example.com", Subject: "Hi", Body: "Hello"})
	if err != nil {
		t.Fatal(err)
	}
	if d.Status != notifier.StatusQueued || len(h.Email.Sent()) != 0 {
		t.Fatalf("a send must only queue: %+v, sent %d", d, len(h.Email.Sent()))
	}

	n, err := h.Deliver(t.Context())
	if err != nil || n != 1 {
		t.Fatalf("Deliver = %d, %v; want 1", n, err)
	}
	sent := h.Email.Sent()
	if len(sent) != 1 || sent[0].Recipient != "a@example.com" || sent[0].Subject != "Hi" || sent[0].DeliveryID != d.ID {
		t.Fatalf("sent = %+v", sent)
	}
	got, err := h.Service.GetDelivery(t.Context(), "app", d.ID)
	if err != nil || got.Status != notifier.StatusSent {
		t.Fatalf("delivery = %+v, %v; want sent", got, err)
	}
}

func TestARepeatedKeyQueuesOnce(t *testing.T) {
	t.Parallel()

	h := notifiertest.New()
	msg := notifier.EmailMessage{Recipient: "a@example.com", Subject: "Hi"}
	first, _ := h.Service.SendEmail(t.Context(), "app", "k", msg)
	again, _ := h.Service.SendEmail(t.Context(), "app", "k", msg)
	if first.ID != again.ID {
		t.Fatalf("a repeat key returned a new delivery: %s vs %s", first.ID, again.ID)
	}
	if _, err := h.Deliver(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(h.Email.Sent()) != 1 {
		t.Fatalf("sent %d emails for one key, want 1", len(h.Email.Sent()))
	}
}

func TestAPermanentFailureFailsTheDeliveryAndIsNotRetried(t *testing.T) {
	t.Parallel()

	h := notifiertest.New()
	h.Email.FailWith(notifier.Permanent(errors.New("mailbox does not exist")))
	d, _ := h.Service.SendEmail(t.Context(), "app", "k", notifier.EmailMessage{Recipient: "a@example.com"})

	if _, err := h.Deliver(t.Context()); err != nil {
		t.Fatal(err)
	}
	got, _ := h.Service.GetDelivery(t.Context(), "app", d.ID)
	if got.Status != notifier.StatusFailed {
		t.Fatalf("status = %s, want failed", got.Status)
	}
	if n, _ := h.Deliver(t.Context()); n != 0 {
		t.Fatalf("a failed delivery was dispatched again (%d)", n)
	}
}

func TestPushIsRecordedToo(t *testing.T) {
	t.Parallel()

	h := notifiertest.New()
	if _, err := h.Service.SendPush(t.Context(), "app", "k", notifier.PushMessage{Recipient: "https://push.example/1", Title: "T"}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Deliver(t.Context()); err != nil {
		t.Fatal(err)
	}
	if got := h.Push.Sent(); len(got) != 1 || got[0].Title != "T" {
		t.Fatalf("push sent = %+v", got)
	}
}
