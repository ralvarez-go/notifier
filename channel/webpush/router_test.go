package webpush_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"go.ralvarez.dev/webpush"

	"go.ralvarez.dev/notifier"
	pushchannel "go.ralvarez.dev/notifier/channel/webpush"
)

// fakeSender records the subscription and notification it is asked to send.
type fakeSender struct {
	err          error
	subscription webpush.Subscription
	notification webpush.Notification
}

func (f *fakeSender) Send(_ context.Context, sub webpush.Subscription, n webpush.Notification) error {
	f.subscription, f.notification = sub, n

	return f.err
}

func TestSendsToTheSubscriptionWithItsKeys(t *testing.T) {
	t.Parallel()

	sender := &fakeSender{} //nolint:exhaustruct // recorded on send
	router := pushchannel.NewRouter(map[string]webpush.Sender{"finance": sender})

	err := router.SendPush(t.Context(), "finance", notifier.PushMessage{ //nolint:exhaustruct // DeliveryID is not used by this channel
		Recipient: "https://push.example/e", P256dh: "pk", Auth: "as", Title: "T", Body: "B", URL: "https://app/x",
	})
	require.NoError(t, err)

	require.Equal(t, "https://push.example/e", sender.subscription.Endpoint)
	require.Equal(t, "pk", sender.subscription.P256dh)
	require.Equal(t, "as", sender.subscription.Auth)
	require.Equal(t, webpush.Notification{Title: "T", Body: "B", URL: "https://app/x"}, sender.notification)
}

func TestAnApplicationWithoutASenderIsAPermanentFailure(t *testing.T) {
	t.Parallel()

	router := pushchannel.NewRouter(nil)

	err := router.SendPush(t.Context(), "gym", notifier.PushMessage{Recipient: "https://push.example/e"}) //nolint:exhaustruct // minimal message
	require.ErrorIs(t, err, notifier.ErrNoSender)

	var classified interface{ IsPermanent() bool }
	require.True(t, errors.As(err, &classified) && classified.IsPermanent())
}

func TestAGoneSubscriptionIsReportedAsTheRecipientBeingGone(t *testing.T) {
	t.Parallel()

	gone := &webpush.SendError{Err: webpush.ErrSubscriptionGone, StatusCode: 410}                 //nolint:exhaustruct // RetryAfter is irrelevant
	router := pushchannel.NewRouter(map[string]webpush.Sender{"finance": &fakeSender{err: gone}}) //nolint:exhaustruct // the error is the point

	err := router.SendPush(t.Context(), "finance", notifier.PushMessage{Recipient: "https://push.example/e"}) //nolint:exhaustruct // minimal message
	require.ErrorIs(t, err, notifier.ErrRecipientGone)
}

func TestAGoneSubscriptionIsNotRetried(t *testing.T) {
	t.Parallel()

	gone := &webpush.SendError{Err: webpush.ErrSubscriptionGone, StatusCode: 410}                 //nolint:exhaustruct // RetryAfter is irrelevant
	router := pushchannel.NewRouter(map[string]webpush.Sender{"finance": &fakeSender{err: gone}}) //nolint:exhaustruct // the error is the point

	err := router.SendPush(t.Context(), "finance", notifier.PushMessage{Recipient: "https://push.example/e"}) //nolint:exhaustruct // minimal message

	var classified interface{ IsPermanent() bool }
	require.True(t, errors.As(err, &classified) && classified.IsPermanent(), "the library's classification survives wrapping")
}
