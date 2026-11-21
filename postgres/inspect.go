package postgres

import (
	"context"
	"fmt"
	"strings"
	"time"

	"go.ralva.dev/lib/conv"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"go.ralva.dev/lib/db/postgres"
	"go.ralva.dev/lib/errkind"

	"go.ralva.dev/notifier"
	"go.ralva.dev/notifier/postgres/db"
)

// Store is also the operator console's read-only inspector.
var _ notifier.Inspector = (*Store)(nil)

// ListAll returns one page of deliveries across applications, newest first. It
// reads one extra row to know whether another page follows.
func (s *Store) ListAll(
	ctx context.Context, filter notifier.AdminFilter, page notifier.Page,
) (notifier.PageResult, error) {
	before := pgtype.UUID{}
	if page.Cursor != "" {
		parsed, err := uuid.Parse(page.Cursor)
		if err != nil {
			return notifier.PageResult{}, errkind.New(errkind.KindInvalid, notifier.ErrInvalidCursor)
		}
		before = postgres.UUIDOf(parsed)
	}

	rows, err := s.q.AdminListDeliveries(ctx, db.AdminListDeliveriesParams{
		Application:   optionalText(filter.Application),
		Before:        before,
		Status:        optionalText(string(filter.Status)),
		Channel:       optionalText(string(filter.Channel)),
		FailureReason: optionalText(filter.FailureReason),
		DeadLetter:    filter.DeadLetter,
		FromTime:      optionalTime(filter.From),
		ToTime:        optionalTime(filter.To),
		States:        stateStrings(filter.States),
		Search:        searchPattern(filter.Search),
		PageLimit:     conv.SatInt32(page.Size + 1),
	})
	if err != nil {
		return notifier.PageResult{}, postgres.MapErr(err, "list all deliveries")
	}

	nextCursor := ""
	if len(rows) > page.Size {
		rows = rows[:page.Size]
		nextCursor = postgres.UUIDString(rows[len(rows)-1].ID)
	}

	deliveries := make([]notifier.Delivery, 0, len(rows))
	for _, row := range rows {
		deliveries = append(deliveries, toListedDelivery(row))
	}

	return notifier.PageResult{Deliveries: deliveries, NextCursor: nextCursor}, nil
}

// CountAll counts the deliveries the filter matches, up to notifier.MaxCount.
func (s *Store) CountAll(ctx context.Context, filter notifier.AdminFilter) (int, error) {
	n, err := s.q.AdminCountDeliveries(ctx, db.AdminCountDeliveriesParams{
		Application:   optionalText(filter.Application),
		Status:        optionalText(string(filter.Status)),
		Channel:       optionalText(string(filter.Channel)),
		FailureReason: optionalText(filter.FailureReason),
		DeadLetter:    filter.DeadLetter,
		FromTime:      optionalTime(filter.From),
		ToTime:        optionalTime(filter.To),
		States:        stateStrings(filter.States),
		Search:        searchPattern(filter.Search),
		CountCap:      notifier.MaxCount,
	})
	if err != nil {
		return 0, postgres.MapErr(err, "count deliveries")
	}

	return int(n), nil
}

// stateStrings is the states as the query takes them; never nil, so the array
// parameter is empty rather than NULL.
func stateStrings(states []notifier.DeliveryState) []string {
	out := make([]string, 0, len(states))
	for _, state := range states {
		out = append(out, string(state))
	}

	return out
}

// toListedDelivery maps a row of the operator listing, which also carries the
// job's attempts and next attempt time.
func toListedDelivery(row db.AdminListDeliveriesRow) notifier.Delivery {
	delivery := notifier.Delivery{
		ID:             postgres.UUIDString(row.ID),
		Application:    row.Application,
		Channel:        notifier.Channel(row.Channel),
		Recipient:      row.Recipient,
		Status:         notifier.Status(row.Status),
		IdempotencyKey: row.IdempotencyKey,
		FailureReason:  row.FailureReason,
		CreatedAt:      row.CreatedAt.UTC(),
		DiscardedAt:    fromTimestamp(row.DiscardedAt),
		Attempts:       int(row.Attempts),
	}
	if row.NextAttemptAt.After(time.Unix(0, 0)) {
		delivery.NextAttemptAt = row.NextAttemptAt.UTC()
	}

	return delivery
}

// Stats counts deliveries created at or after since and reads the queue. The
// reads share one read-only snapshot, so the totals, the breakdowns and the daily
// series describe the same moment.
func (s *Store) Stats(ctx context.Context, since, now time.Time) (notifier.Stats, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return notifier.Stats{}, postgres.MapErr(err, "begin stats snapshot")
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.q.WithTx(tx)

	stats := notifier.Stats{
		ByStatus:         make(map[notifier.Status]int),
		ByChannel:        make(map[notifier.Channel]int),
		FailuresByReason: make(map[string]int),
	}

	statuses, err := q.AdminCountByStatus(ctx, since)
	if err != nil {
		return notifier.Stats{}, postgres.MapErr(err, "count by status")
	}
	for _, row := range statuses {
		stats.ByStatus[notifier.Status(row.Status)] = int(row.N)
		stats.Total += int(row.N)
	}

	channels, err := q.AdminCountByChannel(ctx, since)
	if err != nil {
		return notifier.Stats{}, postgres.MapErr(err, "count by channel")
	}
	for _, row := range channels {
		stats.ByChannel[notifier.Channel(row.Channel)] = int(row.N)
	}

	reasons, err := q.AdminFailureReasons(ctx, since)
	if err != nil {
		return notifier.Stats{}, postgres.MapErr(err, "count failure reasons")
	}
	for _, row := range reasons {
		stats.FailuresByReason[row.FailureReason] = int(row.N)
	}

	daily, err := q.AdminDaily(ctx, since)
	if err != nil {
		return notifier.Stats{}, postgres.MapErr(err, "count by day")
	}
	stats.Daily = fillDays(daily, since, now)

	queue, err := q.AdminQueue(ctx)
	if err != nil {
		return notifier.Stats{}, postgres.MapErr(err, "read queue")
	}
	stats.Queue = notifier.QueueStats{Pending: int(queue.Pending), Retrying: int(queue.Retrying)}
	if queue.Pending > 0 {
		stats.Queue.Oldest = queue.Oldest.UTC()
	}

	return stats, nil
}

// Outcomes counts what finished in [from, to): sends by the time of the send, failures by the
// time of the last failed attempt. The daily series has one entry per UTC day from from's day
// through to's day.
func (s *Store) Outcomes(ctx context.Context, from, to time.Time) (notifier.Outcomes, error) {
	sent, err := s.q.OutcomeSentDaily(ctx, db.OutcomeSentDailyParams{WindowFrom: from, WindowTo: to})
	if err != nil {
		return notifier.Outcomes{}, postgres.MapErr(err, "count sends by day")
	}
	failed, err := s.q.OutcomeFailedDaily(ctx, db.OutcomeFailedDailyParams{WindowFrom: from, WindowTo: to})
	if err != nil {
		return notifier.Outcomes{}, postgres.MapErr(err, "count failures by day")
	}

	out := notifier.Outcomes{FailureReasons: make(map[string]int), Applications: make(map[string]notifier.ApplicationOutcome)}
	byDay := make(map[string]*notifier.DayCount)
	day := func(key string) *notifier.DayCount {
		if byDay[key] == nil {
			byDay[key] = &notifier.DayCount{Day: key}
		}

		return byDay[key]
	}
	for _, row := range sent {
		day(row.Day).Sent += int(row.N)
		out.Sent += int(row.N)
		app := out.Applications[row.Application]
		app.Sent += int(row.N)
		out.Applications[row.Application] = app
	}
	for _, row := range failed {
		day(row.Day).Failed += int(row.N)
		out.Failed += int(row.N)
		out.FailureReasons[row.FailureReason] += int(row.N)
		app := out.Applications[row.Application]
		app.Failed += int(row.N)
		out.Applications[row.Application] = app
	}
	out.Daily = notifier.DaySeries(byDay, from, to)

	return out, nil
}

// Store is also the retention pruner.
var _ notifier.Pruner = (*Store)(nil)

// PruneDeliveries deletes up to limit finished deliveries created before before,
// together with their retired outbox jobs, in one transaction.
func (s *Store) PruneDeliveries(ctx context.Context, before time.Time, limit int) (int, error) {
	removed := 0
	err := postgres.RunInTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := s.q.WithTx(tx)
		ids, err := q.PruneSelectDeliveries(ctx, db.PruneSelectDeliveriesParams{
			Before: before,
			Batch:  conv.SatInt32(limit),
		})
		if err != nil {
			return fmt.Errorf("select deliveries: %w", err)
		}
		if len(ids) == 0 {
			return nil
		}
		if err := q.PruneDeleteOutbox(ctx, ids); err != nil {
			return fmt.Errorf("delete outbox: %w", err)
		}
		n, err := q.PruneDeleteDeliveries(ctx, ids)
		removed = int(n)
		if err != nil {
			return fmt.Errorf("delete deliveries: %w", err)
		}

		return nil
	})
	if err != nil {
		return 0, postgres.MapErr(err, "prune deliveries")
	}

	return removed, nil
}

// Applications lists the applications that have recorded a delivery.
func (s *Store) Applications(ctx context.Context) ([]string, error) {
	apps, err := s.q.AdminApplications(ctx)
	if err != nil {
		return nil, postgres.MapErr(err, "list applications")
	}

	return apps, nil
}

// fillDays turns grouped rows into one entry per UTC day from since through
// now's day, with zeros for days without deliveries, so a chart has no gaps.
func fillDays(rows []db.AdminDailyRow, since, now time.Time) []notifier.DayCount {
	byDay := make(map[string]*notifier.DayCount)
	for _, row := range rows {
		entry := byDay[row.Day]
		if entry == nil {
			entry = &notifier.DayCount{Day: row.Day}
			byDay[row.Day] = entry
		}
		switch notifier.Status(row.Status) {
		case notifier.StatusSent:
			entry.Sent += int(row.N)
		case notifier.StatusFailed:
			entry.Failed += int(row.N)
		case notifier.StatusQueued:
			entry.Queued += int(row.N)
		}
	}

	return notifier.DaySeries(byDay, since, now)
}

// searchEscaper escapes the characters ILIKE treats as wildcards, so a search
// matches them literally.
var searchEscaper = strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)

// searchPattern is a nullable, LIKE-escaped search text: empty means no search.
func searchPattern(text string) pgtype.Text {
	return optionalText(searchEscaper.Replace(text))
}
