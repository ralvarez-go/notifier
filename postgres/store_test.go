package postgres_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	libpg "go.ralva.dev/lib/db/postgres"
	"go.ralva.dev/lib/db/postgres/migrate"
	"go.ralva.dev/lib/db/postgres/pgtest"
	"go.ralva.dev/lib/errkind"

	"go.ralva.dev/notifier"
	"go.ralva.dev/notifier/postgres"
)

// newStoreAndPool starts a throwaway Postgres with the service migrations
// applied and returns both the Store and its underlying pool. Skipped under
// -short (no Docker).
func newStoreAndPool(t *testing.T) (*postgres.Store, *pgxpool.Pool) {
	t.Helper()

	pool := pgtest.NewPool(t, pgtest.Config{ //nolint:exhaustruct // the migrate hook is the whole config
		Migrate: func(ctx context.Context, dsn string) error {
			return migrate.UpDSN(ctx, dsn, migrate.Config{ //nolint:exhaustruct // FS, table and dir are the whole config
				FS: postgres.Migrations, Dir: postgres.MigrationsDir, TableName: postgres.SchemaVersionTable,
			})
		},
	})

	return postgres.New(pool), pool
}

// newStore starts a throwaway Postgres with the service migrations applied and
// returns a Store over it. It is skipped under -short (no Docker).
func newStore(t *testing.T) *postgres.Store {
	t.Helper()

	store, _ := newStoreAndPool(t)
	return store
}

// kindOf returns the corekit kind of err, or KindUnknown.
func kindOf(err error) errkind.Kind {
	if coreErr, ok := errors.AsType[*errkind.Error](err); ok {
		return coreErr.Kind
	}

	return errkind.KindUnknown
}

// newDelivery returns a queued email delivery with a fresh id.
func newDelivery(t *testing.T, application, key string) notifier.Delivery {
	t.Helper()

	id, err := uuid.NewV7()
	require.NoError(t, err)

	return notifier.Delivery{ //nolint:exhaustruct // CreatedAt is set by the database
		ID:             id.String(),
		Application:    application,
		Channel:        notifier.ChannelEmail,
		Recipient:      "a@example.com",
		Status:         notifier.StatusQueued,
		IdempotencyKey: key,
	}
}

func payload() notifier.Payload {
	return notifier.Payload{Channel: notifier.ChannelEmail, Recipient: "a@example.com", Subject: "hi", Body: "there"} //nolint:exhaustruct // an email has no push fields
}

func TestStore_enqueueFindAndGetAreScopedToTheApplication(t *testing.T) {
	store := newStore(t)
	ctx := t.Context()

	created, err := store.Enqueue(ctx, newDelivery(t, "finance", "k1"), payload())
	require.NoError(t, err)
	require.Equal(t, notifier.StatusQueued, created.Status)

	got, err := store.Get(ctx, "finance", created.ID)
	require.NoError(t, err)
	require.Equal(t, created.ID, got.ID)

	found, ok, err := store.FindByKey(ctx, "finance", "k1")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, created.ID, found.ID)

	_, ok, err = store.FindByKey(ctx, "finance", "missing")
	require.NoError(t, err)
	require.False(t, ok)

	_, err = store.Get(ctx, "gym", created.ID)
	require.Equal(t, errkind.KindNotFound, kindOf(err), "another application's delivery is not found")

	_, err = store.Get(ctx, "finance", "not-a-uuid")
	require.Equal(t, errkind.KindNotFound, kindOf(err))
}

func TestStore_idempotencyKeyIsUniquePerApplication(t *testing.T) {
	store := newStore(t)
	ctx := t.Context()

	_, err := store.Enqueue(ctx, newDelivery(t, "finance", "k1"), payload())
	require.NoError(t, err)

	_, err = store.Enqueue(ctx, newDelivery(t, "other", "k1"), payload())
	require.NoError(t, err, "the same key under another application is a different send")

	_, err = store.Enqueue(ctx, newDelivery(t, "finance", "k1"), payload())
	require.Equal(t, errkind.KindConflict, kindOf(err))
}

func TestStore_listPaginatesWithinAnApplication(t *testing.T) {
	store := newStore(t)
	ctx := t.Context()

	for _, key := range []string{"a", "b", "c"} {
		_, err := store.Enqueue(ctx, newDelivery(t, "finance", key), payload())
		require.NoError(t, err)
	}
	_, err := store.Enqueue(ctx, newDelivery(t, "gym", "x"), payload())
	require.NoError(t, err)

	first, err := store.List(ctx, "finance", notifier.ListFilter{}, notifier.Page{Size: 2})
	require.NoError(t, err)
	require.Len(t, first.Deliveries, 2)
	require.NotEmpty(t, first.NextCursor)

	second, err := store.List(ctx, "finance", notifier.ListFilter{}, notifier.Page{Cursor: first.NextCursor, Size: 2})
	require.NoError(t, err)
	require.Len(t, second.Deliveries, 1)
	require.Empty(t, second.NextCursor)
}

func TestStore_claimLeasesJobsAndFinishSettlesTheDelivery(t *testing.T) {
	store := newStore(t)
	ctx := t.Context()
	now := time.Now()

	created, err := store.Enqueue(ctx, newDelivery(t, "finance", "k1"), payload())
	require.NoError(t, err)

	jobs, err := store.Claim(ctx, now.Add(time.Second), 10, time.Minute)
	require.NoError(t, err)
	require.Len(t, jobs, 1)
	require.Equal(t, created.ID, jobs[0].Delivery.ID)
	require.Equal(t, "hi", jobs[0].Payload.Subject)

	again, err := store.Claim(ctx, now.Add(2*time.Second), 10, time.Minute)
	require.NoError(t, err)
	require.Empty(t, again, "a leased job is invisible to other workers")

	expired, err := store.Claim(ctx, now.Add(2*time.Minute), 10, time.Minute)
	require.NoError(t, err)
	require.Len(t, expired, 1, "an unsettled job becomes claimable once its lease expires")

	require.NoError(t, store.Finish(ctx, created.ID, notifier.StatusSent, 1, notifier.Attempt{}))
	got, err := store.Get(ctx, "finance", created.ID)
	require.NoError(t, err)
	require.Equal(t, notifier.StatusSent, got.Status)

	done, err := store.Claim(ctx, now.Add(time.Hour), 10, time.Minute)
	require.NoError(t, err)
	require.Empty(t, done, "a finished job is retired")
}

func TestStore_rescheduleDefersTheJobAndFinishRecordsFailure(t *testing.T) {
	store := newStore(t)
	ctx := t.Context()
	now := time.Now()

	created, err := store.Enqueue(ctx, newDelivery(t, "finance", "k1"), payload())
	require.NoError(t, err)

	jobs, err := store.Claim(ctx, now.Add(time.Second), 10, time.Minute)
	require.NoError(t, err)
	require.Len(t, jobs, 1)

	require.NoError(t, store.Reschedule(ctx, created.ID, 1, now.Add(time.Hour), notifier.Attempt{Reason: "delivery_error"}))

	none, err := store.Claim(ctx, now.Add(30*time.Minute), 10, time.Minute)
	require.NoError(t, err)
	require.Empty(t, none)

	due, err := store.Claim(ctx, now.Add(2*time.Hour), 10, time.Minute)
	require.NoError(t, err)
	require.Len(t, due, 1)
	require.Equal(t, 1, due[0].Attempts)

	require.NoError(t, store.Finish(ctx, created.ID, notifier.StatusFailed, 2, notifier.Attempt{Reason: "retries_exhausted"}))
	got, err := store.Get(ctx, "finance", created.ID)
	require.NoError(t, err)
	require.Equal(t, notifier.StatusFailed, got.Status)
	require.Equal(t, "retries_exhausted", got.FailureReason)
}

func TestStore_listFiltersByStatusAndFailureReason(t *testing.T) {
	store := newStore(t)
	ctx := t.Context()
	now := time.Now()

	gone, err := store.Enqueue(ctx, newDelivery(t, "finance", "a"), payload())
	require.NoError(t, err)
	_, err = store.Enqueue(ctx, newDelivery(t, "finance", "b"), payload())
	require.NoError(t, err)

	_, err = store.Claim(ctx, now.Add(time.Second), 10, time.Minute)
	require.NoError(t, err)
	require.NoError(t, store.Finish(ctx, gone.ID, notifier.StatusFailed, 1, notifier.Attempt{Reason: "recipient_gone"}))

	failed, err := store.List(ctx, "finance", notifier.ListFilter{Status: notifier.StatusFailed}, notifier.Page{Size: 10})
	require.NoError(t, err)
	require.Len(t, failed.Deliveries, 1)

	byReason, err := store.List(ctx, "finance", notifier.ListFilter{FailureReason: "recipient_gone"}, notifier.Page{Size: 10})
	require.NoError(t, err)
	require.Len(t, byReason.Deliveries, 1)
	require.Equal(t, gone.ID, byReason.Deliveries[0].ID)

	none, err := store.List(ctx, "finance", notifier.ListFilter{FailureReason: "something_else"}, notifier.Page{Size: 10})
	require.NoError(t, err)
	require.Empty(t, none.Deliveries)
}

func TestStore_enqueueJoinsAmbientTransaction(t *testing.T) {
	store, pool := newStoreAndPool(t)
	ctx := t.Context()
	txr := libpg.NewTransactor(pool)
	sentinel := errors.New("abort caller transaction")

	err := txr.WithinTx(ctx, func(txCtx context.Context) error {
		_, enqueueErr := store.Enqueue(txCtx, newDelivery(t, "finance", "tx-rollback"), payload())
		require.NoError(t, enqueueErr)
		return sentinel
	})
	require.ErrorIs(t, err, sentinel)

	_, ok, err := store.FindByKey(ctx, "finance", "tx-rollback")
	require.NoError(t, err)
	require.False(t, ok, "rolled-back ambient tx must discard the delivery")

	jobs, err := store.Claim(ctx, time.Now().Add(time.Second), 10, time.Minute)
	require.NoError(t, err)
	require.Empty(t, jobs, "rolled-back ambient tx must discard the outbox job")

	var committed notifier.Delivery
	err = txr.WithinTx(ctx, func(txCtx context.Context) error {
		var enqueueErr error
		committed, enqueueErr = store.Enqueue(txCtx, newDelivery(t, "finance", "tx-commit"), payload())
		return enqueueErr
	})
	require.NoError(t, err)

	found, ok, err := store.FindByKey(ctx, "finance", "tx-commit")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, committed.ID, found.ID)

	jobs, err = store.Claim(ctx, time.Now().Add(time.Second), 10, time.Minute)
	require.NoError(t, err)
	require.Len(t, jobs, 1)
	require.Equal(t, committed.ID, jobs[0].Delivery.ID)
}
