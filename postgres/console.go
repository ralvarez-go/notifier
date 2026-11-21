package postgres

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"go.ralva.dev/lib/db/postgres"
	"go.ralva.dev/lib/errkind"

	"go.ralva.dev/notifier"
	"go.ralva.dev/notifier/postgres/db"
)

// Store is also the operator console's store.
var _ notifier.ConsoleStore = (*Store)(nil)

// Detail returns a delivery with its attempt timeline and payload metadata. The
// payload itself is never selected.
func (s *Store) Detail(ctx context.Context, id string) (notifier.DeliveryDetail, error) {
	parsed, err := uuid.Parse(id)
	if err != nil {
		return notifier.DeliveryDetail{}, errkind.New(errkind.KindNotFound, errors.New("delivery not found"))
	}
	key := postgres.UUIDOf(parsed)

	row, err := s.q.GetDeliveryByID(ctx, key)
	if err != nil {
		return notifier.DeliveryDetail{}, postgres.MapErr(err, "get delivery")
	}
	delivery := toDelivery(row)
	detail := notifier.DeliveryDetail{
		Delivery: delivery,
		Meta:     notifier.PayloadMeta{Channel: delivery.Channel, IdempotencyKey: delivery.IdempotencyKey},
	}

	job, err := s.q.GetJobState(ctx, key)
	switch {
	case err == nil:
		detail.Meta.SizeBytes = int(job.PayloadBytes)
		detail.Meta.AttemptsUsed = int(job.Attempts)
		if !job.Finished {
			detail.Meta.NextRetryAt = job.NextAttemptAt.UTC()
		}
	case !errors.Is(err, pgx.ErrNoRows):
		return notifier.DeliveryDetail{}, postgres.MapErr(err, "get job state")
	}

	attempts, err := s.q.ListAttempts(ctx, key)
	if err != nil {
		return notifier.DeliveryDetail{}, postgres.MapErr(err, "list attempts")
	}
	detail.Attempts = make([]notifier.AttemptRecord, 0, len(attempts))
	for _, attempt := range attempts {
		detail.Attempts = append(detail.Attempts, notifier.AttemptRecord{
			ID:            postgres.UUIDString(attempt.ID),
			No:            int(attempt.AttemptNo),
			StartedAt:     attempt.StartedAt.UTC(),
			Took:          time.Duration(attempt.DurationMs) * time.Millisecond,
			Outcome:       notifier.AttemptOutcome(attempt.Outcome),
			Reason:        attempt.Reason,
			NextAttemptAt: fromTimestamp(attempt.NextAttemptAt),
		})
	}

	return detail, nil
}

// DeadLetterReasons counts the dead letters per failure reason, most frequent first.
func (s *Store) DeadLetterReasons(ctx context.Context, filter notifier.AdminFilter) ([]notifier.ReasonCount, error) {
	rows, err := s.q.DeadLetterReasons(ctx, db.DeadLetterReasonsParams{
		Application: optionalText(filter.Application),
		Channel:     optionalText(string(filter.Channel)),
		Search:      searchPattern(filter.Search),
	})
	if err != nil {
		return nil, postgres.MapErr(err, "count dead-letter reasons")
	}

	out := make([]notifier.ReasonCount, 0, len(rows))
	for _, row := range rows {
		out = append(out, notifier.ReasonCount{Reason: row.FailureReason, Count: int(row.N)})
	}

	return out, nil
}

// RetryDeadLetters puts each dead letter back in the queue with a fresh job, in
// one transaction: status queued, reason cleared, attempts reset, due now, and an
// operator-retry marker on the timeline.
func (s *Store) RetryDeadLetters(
	ctx context.Context, operator string, ids []string, now time.Time,
) (notifier.BulkResult, error) {
	parsed := parseIDs(ids)
	var moved []pgtype.UUID

	err := postgres.RunInTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := s.q.WithTx(tx)

		rows, err := q.RetryDeadLetters(ctx, parsed.keys)
		if err != nil {
			return err //nolint:wrapcheck // mapped below, outside the transaction
		}
		if len(rows) == 0 {
			return nil
		}
		moved = make([]pgtype.UUID, 0, len(rows))
		for _, row := range rows {
			moved = append(moved, row.ID)
		}
		if _, err = q.ResetOutbox(ctx, db.ResetOutboxParams{Ids: moved, Due: now}); err != nil {
			return err //nolint:wrapcheck // mapped below, outside the transaction
		}

		marker := notifier.Attempt{StartedAt: now, Reason: notifier.ReasonOperatorRetry}
		for _, id := range moved {
			if err = insertAttempt(ctx, q, uuid.UUID(id.Bytes), 0, notifier.OutcomeRescheduled, marker, now); err != nil {
				return err
			}
		}

		return s.recordRetries(ctx, q, rows, operator, now)
	})
	if err != nil {
		return notifier.BulkResult{}, postgres.MapErr(err, "retry dead letters")
	}

	return s.withReasons(ctx, bulkResult(ids, moved), skipRetry), nil
}

// DiscardDeadLetters sets discarded_at on each dead letter.
func (s *Store) DiscardDeadLetters(ctx context.Context, ids []string, now time.Time) (notifier.BulkResult, error) {
	parsed := parseIDs(ids)

	moved, err := s.q.DiscardDeadLetters(ctx, db.DiscardDeadLettersParams{
		Ids: parsed.keys, DiscardedAt: pgtype.Timestamptz{Time: now, Valid: true},
	})
	if err != nil {
		return notifier.BulkResult{}, postgres.MapErr(err, "discard dead letters")
	}

	return s.withReasons(ctx, bulkResult(ids, moved), skipDiscard), nil
}

// bulkAction is the action a bulk result is about, which decides what "already applied" means.
type bulkAction int

const (
	skipRetry bulkAction = iota
	skipDiscard
)

// withReasons says why each skipped id was left alone: no such delivery, already retried or
// discarded, or simply not a dead letter. A failed lookup leaves the reasons unset, so the
// caller falls back to "not eligible" instead of failing a bulk action that already ran.
func (s *Store) withReasons(ctx context.Context, result notifier.BulkResult, action bulkAction) notifier.BulkResult {
	if len(result.Skipped) == 0 {
		return result
	}
	rows, err := s.q.BulkStates(ctx, parseIDs(result.Skipped).keys)
	if err != nil {
		return result
	}

	states := make(map[string]db.BulkStatesRow, len(rows))
	for _, row := range rows {
		states[postgres.UUIDString(row.ID)] = row
	}
	result.Reasons = make(map[string]notifier.SkipReason, len(result.Skipped))
	for _, id := range result.Skipped {
		state, found := states[id]
		switch {
		case !found:
			result.Reasons[id] = notifier.SkipNotFound
		case action == skipDiscard && state.Discarded:
			result.Reasons[id] = notifier.SkipAlreadyApplied
		case action == skipRetry && state.Retried && notifier.Status(state.Status) != notifier.StatusFailed:
			result.Reasons[id] = notifier.SkipAlreadyApplied
		default:
			result.Reasons[id] = notifier.SkipNotEligible
		}
	}

	return result
}

// parsedIDs are the ids that are valid UUIDs; the rest cannot exist.
type parsedIDs struct {
	keys []pgtype.UUID
}

// parseIDs keeps the ids that parse as UUIDs.
func parseIDs(ids []string) parsedIDs {
	keys := make([]pgtype.UUID, 0, len(ids))
	for _, id := range ids {
		if parsed, err := uuid.Parse(id); err == nil {
			keys = append(keys, postgres.UUIDOf(parsed))
		}
	}

	return parsedIDs{keys: keys}
}

// bulkResult splits the requested ids into those an action changed and the rest,
// keeping the requested order.
func bulkResult(requested []string, changed []pgtype.UUID) notifier.BulkResult {
	done := make(map[string]struct{}, len(changed))
	for _, id := range changed {
		done[postgres.UUIDString(id)] = struct{}{}
	}

	var result notifier.BulkResult
	for _, id := range requested {
		if _, ok := done[id]; ok {
			result.Applied = append(result.Applied, id)
		} else {
			result.Skipped = append(result.Skipped, id)
		}
	}

	return result
}

// QueueState reads the pending jobs, pause state and recent sends per application.
func (s *Store) QueueState(ctx context.Context, since, previousSince time.Time) (notifier.QueueSnapshot, error) {
	byApp := make(map[string]*notifier.ApplicationQueue)
	entry := func(application string) *notifier.ApplicationQueue {
		if byApp[application] == nil {
			byApp[application] = &notifier.ApplicationQueue{Application: application}
		}

		return byApp[application]
	}

	pending, err := s.q.QueueByApplication(ctx)
	if err != nil {
		return notifier.QueueSnapshot{}, postgres.MapErr(err, "read queue by application")
	}
	for _, row := range pending {
		app := entry(row.Application)
		app.Waiting, app.Retrying, app.Oldest = int(row.Waiting), int(row.Retrying), row.Oldest.UTC()
	}

	sent, err := s.q.SentByApplication(ctx, db.SentByApplicationParams{Since: since, PreviousSince: previousSince})
	if err != nil {
		return notifier.QueueSnapshot{}, postgres.MapErr(err, "read throughput")
	}
	for _, row := range sent {
		app := entry(row.Application)
		app.SentInWindow, app.PreviousSentInWindow = int(row.N), int(row.Previous)
	}

	var snapshot notifier.QueueSnapshot
	states, err := s.q.ListQueueStates(ctx)
	if err != nil {
		return notifier.QueueSnapshot{}, postgres.MapErr(err, "read queue state")
	}
	for _, row := range states {
		switch {
		case row.Application == notifier.AllApplications:
			snapshot.AllPaused = row.Paused
		case row.Paused:
			entry(row.Application).Paused = true
		}
	}

	for _, app := range byApp {
		snapshot.Applications = append(snapshot.Applications, *app)
	}
	slices.SortFunc(snapshot.Applications, func(a, b notifier.ApplicationQueue) int {
		return cmp.Compare(a.Application, b.Application)
	})

	return snapshot, nil
}

// SetPaused pauses or resumes one application, or all of them.
func (s *Store) SetPaused(ctx context.Context, application string, paused bool, by string, now time.Time) error {
	if err := s.q.UpsertQueueState(ctx, db.UpsertQueueStateParams{
		Application: application, Paused: paused, PausedBy: by, UpdatedAt: now,
	}); err != nil {
		return postgres.MapErr(err, "set queue state")
	}

	return nil
}

// ResumeAll clears the global pause and every application's pause.
func (s *Store) ResumeAll(ctx context.Context, by string, now time.Time) error {
	if err := s.q.ResumeAllQueueStates(ctx, db.ResumeAllQueueStatesParams{PausedBy: by, UpdatedAt: now}); err != nil {
		return postgres.MapErr(err, "resume all queues")
	}

	return nil
}

// FailureReasons counts the deliveries created in [from, to) that failed, by reason.
func (s *Store) FailureReasons(
	ctx context.Context, application string, from, to time.Time,
) (map[string]int, error) {
	rows, err := s.q.FailureReasonsBetween(ctx, db.FailureReasonsBetweenParams{
		WindowFrom: from, WindowTo: to, Application: optionalText(application),
	})
	if err != nil {
		return nil, postgres.MapErr(err, "count failure reasons")
	}

	out := make(map[string]int, len(rows))
	for _, row := range rows {
		out[row.FailureReason] = int(row.N)
	}

	return out, nil
}

// ApplicationStats counts one application's deliveries created since since.
func (s *Store) ApplicationStats(
	ctx context.Context, application string, since time.Time,
) (notifier.ApplicationStats, error) {
	statuses, err := s.q.ApplicationStatusCounts(ctx, db.ApplicationStatusCountsParams{
		Application: application, Since: since,
	})
	if err != nil {
		return notifier.ApplicationStats{}, postgres.MapErr(err, "count application statuses")
	}

	var stats notifier.ApplicationStats
	for _, row := range statuses {
		switch notifier.Status(row.Status) {
		case notifier.StatusSent:
			stats.Sent = int(row.N)
		case notifier.StatusFailed:
			stats.Failed = int(row.N)
		case notifier.StatusQueued:
			stats.Queued = int(row.N)
		}
	}

	reasons, err := s.q.ApplicationFailureReasons(ctx, db.ApplicationFailureReasonsParams{
		Application: application, Since: since,
	})
	if err != nil {
		return notifier.ApplicationStats{}, postgres.MapErr(err, "count application failure reasons")
	}
	for _, row := range reasons {
		stats.Reasons = append(stats.Reasons, notifier.ReasonCount{Reason: row.FailureReason, Count: int(row.N)})
	}
	slices.SortFunc(stats.Reasons, func(a, b notifier.ReasonCount) int {
		return cmp.Or(cmp.Compare(b.Count, a.Count), cmp.Compare(a.Reason, b.Reason))
	})

	return stats, nil
}

// SaveDomainReport replaces an application's stored sender-domain check, in one transaction.
func (s *Store) SaveDomainReport(ctx context.Context, application string, report notifier.DomainReport) error {
	err := postgres.RunInTx(ctx, s.pool, func(tx pgx.Tx) error {
		q := s.q.WithTx(tx)
		// The new report replaces the old one whole, so a kind it no longer has does not linger.
		if err := q.DeleteDomainChecks(ctx, application); err != nil {
			return fmt.Errorf("delete domain checks: %w", err)
		}
		for _, check := range report.Checks {
			err := q.UpsertDomainCheck(ctx, db.UpsertDomainCheckParams{
				Application: application, Kind: check.Kind, Domain: report.Domain, Name: check.Name,
				Result: string(check.Result), Record: check.Record, Detail: check.Detail, CheckedAt: report.CheckedAt.UTC(),
			})
			if err != nil {
				return fmt.Errorf("upsert domain check: %w", err)
			}
		}

		return nil
	})
	if err != nil {
		return postgres.MapErr(err, "save domain report")
	}

	return nil
}

// DomainReports returns the stored sender-domain check of every application that has one.
func (s *Store) DomainReports(ctx context.Context) (map[string]notifier.DomainReport, error) {
	rows, err := s.q.ListDomainChecks(ctx)
	if err != nil {
		return nil, postgres.MapErr(err, "list domain checks")
	}

	reports := make(map[string]notifier.DomainReport)
	for _, row := range rows {
		report := reports[row.Application]
		report.Domain, report.CheckedAt = row.Domain, row.CheckedAt.UTC()
		report.Checks = append(report.Checks, notifier.DomainCheck{
			Kind: row.Kind, Name: row.Name, Result: notifier.CheckResult(row.Result), Record: row.Record, Detail: row.Detail,
		})
		reports[row.Application] = report
	}

	return reports, nil
}

// Ping reports whether the database is reachable.
func (s *Store) Ping(ctx context.Context) error {
	if err := s.pool.Ping(ctx); err != nil {
		return postgres.MapErr(err, "ping database")
	}

	return nil
}

// OldestJob returns the pending job that has waited longest.
func (s *Store) OldestJob(ctx context.Context) (notifier.OldestJob, bool, error) {
	row, err := s.q.OldestPendingJob(ctx)
	if errors.Is(err, pgx.ErrNoRows) {
		return notifier.OldestJob{}, false, nil
	}
	if err != nil {
		return notifier.OldestJob{}, false, postgres.MapErr(err, "oldest pending job")
	}

	return notifier.OldestJob{
		Delivery: notifier.Delivery{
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
			NextAttemptAt:  row.NextAttemptAt.UTC(),
		},
		LastReason: row.LastReason,
	}, true, nil
}

// ListSenders returns the sender settings saved in the console, ordered by application.
func (s *Store) ListSenders(ctx context.Context) ([]notifier.SenderSettings, error) {
	rows, err := s.q.ListSenders(ctx)
	if err != nil {
		return nil, postgres.MapErr(err, "list senders")
	}

	out := make([]notifier.SenderSettings, 0, len(rows))
	for _, row := range rows {
		out = append(out, notifier.SenderSettings{
			Application: row.Application, From: row.FromAddress, FromName: row.FromName, ReplyTo: row.ReplyTo,
			DKIMSelector: row.DkimSelector, UpdatedAt: row.UpdatedAt, UpdatedBy: row.UpdatedBy,
		})
	}

	return out, nil
}

// PutSender creates or replaces an application's saved sender settings.
func (s *Store) PutSender(ctx context.Context, settings notifier.SenderSettings) error {
	err := s.q.UpsertSender(ctx, db.UpsertSenderParams{
		Application: settings.Application, FromAddress: settings.From, FromName: settings.FromName,
		ReplyTo: settings.ReplyTo, DkimSelector: settings.DKIMSelector, UpdatedAt: settings.UpdatedAt.UTC(),
		UpdatedBy: settings.UpdatedBy,
	})
	if err != nil {
		return postgres.MapErr(err, "put sender")
	}

	return nil
}

// DeleteSender removes an application's saved sender settings, reporting whether there were any.
func (s *Store) DeleteSender(ctx context.Context, application string) (bool, error) {
	n, err := s.q.DeleteSender(ctx, application)
	if err != nil {
		return false, postgres.MapErr(err, "delete sender")
	}

	return n > 0, nil
}

// ListApplications returns every registered application with its push settings and limits.
func (s *Store) ListApplications(ctx context.Context) ([]notifier.Application, error) {
	apps, err := s.q.ListApplications(ctx)
	if err != nil {
		return nil, postgres.MapErr(err, "list applications")
	}
	pushes, err := s.q.ListApplicationPush(ctx)
	if err != nil {
		return nil, postgres.MapErr(err, "list application push")
	}
	limits, err := s.q.ListApplicationLimits(ctx)
	if err != nil {
		return nil, postgres.MapErr(err, "list application limits")
	}

	byCode := make(map[string]*notifier.Application, len(apps))
	out := make([]notifier.Application, 0, len(apps))
	for _, row := range apps {
		app := notifier.Application{Code: row.Code, CreatedAt: row.CreatedAt, CreatedBy: row.CreatedBy}
		if row.ArchivedAt.Valid {
			archived := row.ArchivedAt.Time
			app.ArchivedAt = &archived
		}
		out = append(out, app)
	}
	for i := range out {
		byCode[out[i].Code] = &out[i]
	}
	for _, row := range pushes {
		if app, ok := byCode[row.Application]; ok {
			app.Push = &notifier.PushSettings{
				Subscriber: row.Subscriber, PublicKey: row.VapidPublicKey, PrivateKeyFile: row.VapidPrivateKeyFile,
				AllowedHosts: row.AllowedHosts, UpdatedAt: row.UpdatedAt, UpdatedBy: row.UpdatedBy,
			}
		}
	}
	for _, row := range limits {
		if app, ok := byCode[row.Application]; ok {
			app.Limits = &notifier.RateLimits{
				EmailPerMinute: int(row.EmailPerMinute), PushPerMinute: int(row.PushPerMinute), EmailPerDay: int(row.EmailPerDay),
			}
		}
	}

	return out, nil
}

// SeedApplication inserts what is missing for the application and never overwrites a row.
func (s *Store) SeedApplication(ctx context.Context, app notifier.Application) error {
	now := app.CreatedAt.UTC()
	if _, err := s.q.SeedApplication(ctx, db.SeedApplicationParams{
		Code: app.Code, CreatedAt: now, CreatedBy: app.CreatedBy,
	}); err != nil {
		return postgres.MapErr(err, "seed application")
	}
	if p := app.Push; p != nil {
		hosts := p.AllowedHosts
		if hosts == nil {
			hosts = []string{}
		}
		if _, err := s.q.SeedApplicationPush(ctx, db.SeedApplicationPushParams{
			Application: app.Code, Subscriber: p.Subscriber, VapidPublicKey: p.PublicKey,
			VapidPrivateKeyFile: p.PrivateKeyFile, AllowedHosts: hosts, UpdatedAt: now, UpdatedBy: app.CreatedBy,
		}); err != nil {
			return postgres.MapErr(err, "seed application push")
		}
	}
	if l := app.Limits; l != nil {
		if _, err := s.q.SeedApplicationLimits(ctx, db.SeedApplicationLimitsParams{
			Application: app.Code, EmailPerMinute: clampInt32(l.EmailPerMinute), PushPerMinute: clampInt32(l.PushPerMinute),
			EmailPerDay: clampInt32(l.EmailPerDay), UpdatedAt: now, UpdatedBy: app.CreatedBy,
		}); err != nil {
			return postgres.MapErr(err, "seed application limits")
		}
	}
	return nil
}

// clampInt32 narrows a rate cap to the column's integer, saturating instead of wrapping.
func clampInt32(v int) int32 {
	return int32(max(0, min(v, math.MaxInt32)))
}
