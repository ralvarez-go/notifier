package notifier_test

import (
	"bytes"
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"go.ralvarez.dev/corekit"

	"go.ralvarez.dev/notifier"
)

// fakeResolver answers TXT lookups from a map; a missing name is NXDOMAIN.
type fakeResolver struct {
	records map[string][]string
	failing map[string]error
}

func (r fakeResolver) LookupTXT(_ context.Context, name string) ([]string, error) {
	if err, ok := r.failing[name]; ok {
		return nil, err
	}
	if records, ok := r.records[name]; ok {
		return records, nil
	}

	return nil, &net.DNSError{Err: "no such host", Name: name, IsNotFound: true}
}

// fakeProbe is a dependency probe with a fixed answer.
type fakeProbe struct {
	err  error
	name string
}

func (p fakeProbe) Name() string { return p.name }

func (p fakeProbe) Check(context.Context) error { return p.err }

// consoleFixture is a Console over the memory store with a controllable clock.
type consoleFixture struct {
	*fixture
	console  *notifier.Console
	resolver fakeResolver
	logs     *bytes.Buffer
}

func newConsoleFixture(t *testing.T, probes ...notifier.Probe) *consoleFixture {
	t.Helper()

	f := newFixture(t, 3)
	cf := &consoleFixture{fixture: f, logs: &bytes.Buffer{}, resolver: fakeResolver{
		records: map[string][]string{}, failing: map[string]error{},
	}}
	catalog := notifier.NewStaticCatalog([]notifier.AppInfo{
		{
			Name: "finance",
			Email: &notifier.EmailInfo{
				From: "Finance <noreply@example.com>", DKIMSelector: "s1",
				Transport: notifier.SMTPInfo{Host: "smtp.example.com", Port: 587, TLS: "starttls"},
			},
			Push:   &notifier.PushInfo{Subscriber: "mailto:ops@example.com", PublicKeyFingerprint: "ab:cd"},
			Limits: notifier.RateLimits{EmailPerMinute: 5, EmailPerDay: 100},
		},
		{Name: "gym", Email: &notifier.EmailInfo{From: "gym@example.org"}},
	})
	cf.console = notifier.NewConsole(notifier.ConsoleConfig{ //nolint:exhaustruct // defaults for the rest
		Store:     f.repo,
		Inspector: f.repo,
		Sender:    f.service,
		Usage:     f.repo,
		Catalog:   catalog,
		Worker:    f.worker,
		Resolver:  cf.resolver,
		History:   notifier.NewQueueHistory(3),
		Logger:    slog.New(slog.NewTextHandler(cf.logs, nil)),
		Now:       func() time.Time { return f.now },
		Probes:    probes,
	})

	return cf
}

// store records a delivery with a chosen creation time and failure reason.
func (f *consoleFixture) failed(t *testing.T, application, key, reason string, created time.Time) string {
	t.Helper()

	id, err := uuid.NewV7()
	require.NoError(t, err)
	_, err = f.repo.Enqueue(t.Context(), notifier.Delivery{ //nolint:exhaustruct // the rest is not under test
		ID: id.String(), Application: application, Channel: notifier.ChannelEmail,
		Recipient: "p@example.com", Status: notifier.StatusQueued, IdempotencyKey: key, CreatedAt: created,
	}, notifier.Payload{Channel: notifier.ChannelEmail, Recipient: "p@example.com"})
	require.NoError(t, err)
	require.NoError(t, f.repo.Finish(t.Context(), id.String(), notifier.StatusFailed, 1,
		notifier.Attempt{StartedAt: created, Reason: reason}))

	return id.String()
}

// queued stores a pending delivery with a chosen creation time.
func (f *consoleFixture) queued(t *testing.T, application, key string, created time.Time) {
	t.Helper()

	id, err := uuid.NewV7()
	require.NoError(t, err)
	_, err = f.repo.Enqueue(t.Context(), notifier.Delivery{ //nolint:exhaustruct // the rest is not under test
		ID: id.String(), Application: application, Channel: notifier.ChannelEmail,
		Recipient: "p@example.com", Status: notifier.StatusQueued, IdempotencyKey: key, CreatedAt: created,
	}, notifier.Payload{Channel: notifier.ChannelEmail, Recipient: "p@example.com"})
	require.NoError(t, err)
}

func kindOf(err error) corekit.Kind {
	if typed, ok := errors.AsType[*corekit.Error](err); ok {
		return typed.Kind
	}

	return corekit.KindUnknown
}

func TestConsoleDetailAddsTheMaximumAttemptsAndNeverTheBody(t *testing.T) {
	t.Parallel()

	f := newConsoleFixture(t)
	delivery := f.send(t, "k1")

	detail, err := f.console.Detail(t.Context(), delivery.ID)
	require.NoError(t, err)
	require.Equal(t, 3, detail.Meta.MaxAttempts)
	require.Equal(t, "k1", detail.Meta.IdempotencyKey)
	require.NotContains(t, fmt.Sprintf("%+v", detail), "there", "the body is not part of the detail")

	_, err = f.console.Detail(t.Context(), uuid.NewString())
	require.Equal(t, corekit.KindNotFound, kindOf(err))
	_, err = f.console.Detail(t.Context(), " ")
	require.Equal(t, corekit.KindInvalid, kindOf(err))
}

func TestConsoleDeadLetterRetryAndDiscardAreBoundedIdempotentAndAudited(t *testing.T) {
	t.Parallel()

	f := newConsoleFixture(t)
	retry := f.failed(t, "finance", "k1", "recipient_gone", f.now)
	discard := f.failed(t, "finance", "k2", "retries_exhausted", f.now)

	page, err := f.console.DeadLetters(t.Context(), notifier.AdminFilter{}, notifier.Page{})
	require.NoError(t, err)
	require.Len(t, page.Deliveries, 2)

	reasons, err := f.console.DeadLetterReasons(t.Context(), notifier.AdminFilter{})
	require.NoError(t, err)
	require.Len(t, reasons, 2)

	retried, err := f.console.RetryDeadLetters(t.Context(), "op-1", []string{retry, retry})
	require.NoError(t, err)
	require.Equal(t, []string{retry}, retried.Applied, "duplicates are collapsed")
	again, err := f.console.RetryDeadLetters(t.Context(), "op-1", []string{retry})
	require.NoError(t, err)
	require.Empty(t, again.Applied)

	discarded, err := f.console.DiscardDeadLetters(t.Context(), "op-1", []string{discard})
	require.NoError(t, err)
	require.Equal(t, []string{discard}, discarded.Applied)
	page, err = f.console.DeadLetters(t.Context(), notifier.AdminFilter{}, notifier.Page{})
	require.NoError(t, err)
	require.Empty(t, page.Deliveries)

	require.Contains(t, f.logs.String(), "action=dead_letter_retry")
	require.Contains(t, f.logs.String(), "operator=op-1")
	require.NotContains(t, f.logs.String(), "p@example.com", "the audit log carries no recipient")

	tooMany := make([]string, notifier.MaxBulk+1)
	for i := range tooMany {
		tooMany[i] = uuid.NewString()
	}
	for name, ids := range map[string][]string{"none": nil, "too many": tooMany} {
		_, err = f.console.RetryDeadLetters(t.Context(), "op-1", ids)
		require.Equal(t, corekit.KindInvalid, kindOf(err), name)
		_, err = f.console.DiscardDeadLetters(t.Context(), "op-1", ids)
		require.Equal(t, corekit.KindInvalid, kindOf(err), name)
	}
	_, err = f.console.RetryDeadLetters(t.Context(), "", []string{retry})
	require.Equal(t, corekit.KindInvalid, kindOf(err), "an operator is required to audit")
}

func TestConsoleQueueReportsEveryApplicationPausesAndThroughput(t *testing.T) {
	t.Parallel()

	f := newConsoleFixture(t)
	f.send(t, "k1")
	sent := f.send(t, "k2")
	_, err := f.runOnce(t, f.worker) // both sent now
	require.NoError(t, err)
	require.NotEmpty(t, sent.ID)
	f.send(t, "k3")
	f.send(t, "k4")

	require.NoError(t, f.console.PauseApplication(t.Context(), "op", "gym"))
	overview, err := f.console.Queue(t.Context())
	require.NoError(t, err)

	require.Equal(t, 2, overview.Waiting)
	require.False(t, overview.AllPaused)
	require.Equal(t, 3, overview.MaxAttempts)
	require.Len(t, overview.Schedule, 2)
	require.False(t, overview.Oldest.IsZero())
	require.InDelta(t, 0.4, overview.ThroughputPerMin, 0.001, "2 sends over 5 minutes")
	require.Len(t, overview.Applications, 2, "gym is listed from the catalog although nothing is pending")
	require.Equal(t, "finance", overview.Applications[0].Application)
	require.Equal(t, 2, overview.Applications[0].Waiting)
	require.True(t, overview.Applications[1].Paused)

	require.NoError(t, f.console.PauseAll(t.Context(), "op"))
	overview, err = f.console.Queue(t.Context())
	require.NoError(t, err)
	require.True(t, overview.AllPaused)

	require.NoError(t, f.console.ResumeAll(t.Context(), "op"))
	overview, err = f.console.Queue(t.Context())
	require.NoError(t, err)
	require.False(t, overview.AllPaused)
	require.False(t, overview.Applications[1].Paused)

	require.Equal(t, corekit.KindInvalid, kindOf(f.console.PauseApplication(t.Context(), "op", " ")))
	require.Equal(t, corekit.KindInvalid, kindOf(f.console.PauseApplication(t.Context(), "", "gym")))
}

func TestConsoleFailuresCompareWithThePreviousWindow(t *testing.T) {
	t.Parallel()

	f := newConsoleFixture(t)
	hour := time.Hour
	// Current window (last hour): 3 gone, 1 exhausted. Previous hour: 1 gone, 2 rejected.
	for i := range 3 {
		f.failed(t, "finance", fmt.Sprintf("c%d", i), "recipient_gone", f.now.Add(-10*time.Minute))
	}
	f.failed(t, "finance", "c3", "retries_exhausted", f.now.Add(-20*time.Minute))
	f.failed(t, "finance", "p0", "recipient_gone", f.now.Add(-90*time.Minute))
	f.failed(t, "finance", "p1", "rejected_by_channel", f.now.Add(-80*time.Minute))
	f.failed(t, "finance", "p2", "rejected_by_channel", f.now.Add(-70*time.Minute))
	f.failed(t, "gym", "g0", "recipient_gone", f.now.Add(-5*time.Minute))

	analysis, err := f.console.Failures(t.Context(), "finance", hour)
	require.NoError(t, err)
	require.Equal(t, 4, analysis.Total)
	require.Equal(t, 3, analysis.PreviousTotal)
	require.Equal(t, []notifier.FailureReason{
		{Reason: "recipient_gone", Count: 3, Share: 0.75, Previous: 1, Delta: 2},
		{Reason: "retries_exhausted", Count: 1, Share: 0.25, Previous: 0, Delta: 1},
		{Reason: "rejected_by_channel", Count: 0, Share: 0, Previous: 2, Delta: -2},
	}, analysis.Reasons)

	all, err := f.console.Failures(t.Context(), "", hour)
	require.NoError(t, err)
	require.Equal(t, 5, all.Total)

	for _, window := range []time.Duration{0, time.Second, 91 * 24 * time.Hour} {
		_, err = f.console.Failures(t.Context(), "", window)
		require.Equal(t, corekit.KindInvalid, kindOf(err), window.String())
	}
}

func TestConsoleApplicationDetailAndLimitsUsage(t *testing.T) {
	t.Parallel()

	f := newConsoleFixture(t)
	f.send(t, "k1")
	f.send(t, "k2")
	_, err := f.runOnce(t, f.worker)
	require.NoError(t, err)
	f.send(t, "k3")

	detail, err := f.console.Application(t.Context(), "finance")
	require.NoError(t, err)
	require.Equal(t, "finance", detail.Info.Name)
	require.Equal(t, "smtp.example.com", detail.Info.Email.Transport.Host)
	require.Equal(t, 2, detail.Stats.Sent)
	require.Equal(t, 1, detail.Stats.Queued)
	require.Len(t, detail.Recent, 3)

	usage, err := f.console.Limits(t.Context(), "finance")
	require.NoError(t, err)
	require.Equal(t, 5, usage.Limits.EmailPerMinute)
	require.Equal(t, 2, usage.EmailThisMinute)
	require.Equal(t, 2, usage.EmailToday)
	require.Zero(t, usage.PushThisMinute)

	_, err = f.console.Application(t.Context(), "nope")
	require.Equal(t, corekit.KindNotFound, kindOf(err))
	_, err = f.console.Limits(t.Context(), "nope")
	require.Equal(t, corekit.KindNotFound, kindOf(err))
	require.Len(t, f.console.Applications(), 2)
}

func TestConsoleCheckDomainGradesSPFDKIMAndDMARC(t *testing.T) {
	t.Parallel()

	f := newConsoleFixture(t)
	f.resolver.records["example.com"] = []string{"v=spf1 include:_spf.example.net -all", "unrelated"}
	f.resolver.records["s1._domainkey.example.com"] = []string{"v=DKIM1; k=rsa; p=MIGf"}
	f.resolver.records["_dmarc.example.com"] = []string{"v=DMARC1; p=none; rua=mailto:d@example.com"}

	report, err := f.console.CheckDomain(t.Context(), "finance")
	require.NoError(t, err)
	require.Equal(t, "example.com", report.Domain)
	require.Len(t, report.Checks, 3)
	require.Equal(t, notifier.CheckSPF, report.Checks[0].Kind)
	require.Equal(t, notifier.CheckPass, report.Checks[0].Result)
	require.Contains(t, report.Checks[0].Record, "v=spf1")
	require.Equal(t, notifier.CheckPass, report.Checks[1].Result)
	require.Equal(t, notifier.CheckWarn, report.Checks[2].Result, "monitor-only DMARC is a warning")

	// gym.example.org publishes nothing and configures no selector.
	report, err = f.console.CheckDomain(t.Context(), "gym")
	require.NoError(t, err)
	require.Equal(t, notifier.CheckFail, report.Checks[0].Result)
	require.Equal(t, notifier.CheckWarn, report.Checks[1].Result, "no selector: DKIM cannot be checked")
	require.Equal(t, notifier.CheckFail, report.Checks[2].Result)

	_, err = f.console.CheckDomain(t.Context(), "nope")
	require.Equal(t, corekit.KindNotFound, kindOf(err))
}

func TestConsoleCheckDomainRecordVariants(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		records map[string][]string
		failing map[string]error
		kind    int
		want    notifier.CheckResult
	}{
		"spf soft fail":      {records: map[string][]string{"example.com": {"v=spf1 a ~all"}}, want: notifier.CheckPass},
		"spf neutral":        {records: map[string][]string{"example.com": {"v=spf1 a ?all"}}, want: notifier.CheckWarn},
		"spf allows all":     {records: map[string][]string{"example.com": {"v=spf1 +all"}}, want: notifier.CheckFail},
		"spf no all":         {records: map[string][]string{"example.com": {"v=spf1 a"}}, want: notifier.CheckWarn},
		"spf twice":          {records: map[string][]string{"example.com": {"v=spf1 -all", "v=spf1 ~all"}}, want: notifier.CheckFail},
		"spf lookup timeout": {failing: map[string]error{"example.com": context.DeadlineExceeded}, want: notifier.CheckWarn},
		"dkim revoked": {
			records: map[string][]string{"s1._domainkey.example.com": {"v=DKIM1; p="}}, kind: 1, want: notifier.CheckFail,
		},
		"dkim missing": {kind: 1, want: notifier.CheckFail},
		"dmarc reject": {
			records: map[string][]string{"_dmarc.example.com": {"v=DMARC1; p=reject"}}, kind: 2, want: notifier.CheckPass,
		},
		"dmarc no policy": {
			records: map[string][]string{"_dmarc.example.com": {"v=DMARC1; rua=mailto:x@example.com"}}, kind: 2,
			want: notifier.CheckFail,
		},
	} {
		f := newConsoleFixture(t)
		maps.Copy(f.resolver.records, tc.records)
		maps.Copy(f.resolver.failing, tc.failing)

		report, err := f.console.CheckDomain(t.Context(), "finance")
		require.NoError(t, err, name)
		require.Equal(t, tc.want, report.Checks[tc.kind].Result, name)
	}
}

func TestConsoleTestSendQueuesAMarkedNormalDelivery(t *testing.T) {
	t.Parallel()

	f := newConsoleFixture(t)
	delivery, err := f.console.TestSend(t.Context(), "op-1", notifier.TestSendRequest{
		Application: "finance", Channel: notifier.ChannelEmail, Recipient: "me@example.com",
	})
	require.NoError(t, err)
	require.Equal(t, notifier.StatusQueued, delivery.Status)
	require.True(t, strings.HasPrefix(delivery.IdempotencyKey, "console-test-"))
	_, parseErr := uuid.Parse(strings.TrimPrefix(delivery.IdempotencyKey, "console-test-"))
	require.NoError(t, parseErr)

	_, err = f.runOnce(t, f.worker)
	require.NoError(t, err)
	require.Len(t, f.sender.email, 1)
	require.Contains(t, f.sender.email[0].Subject, "[TEST]")
	require.Contains(t, f.sender.email[0].Body, "not a real notification")

	push, err := f.console.TestSend(t.Context(), "op-1", notifier.TestSendRequest{
		Application: "finance", Channel: notifier.ChannelPush, Recipient: "https://push.example.com/x",
		P256dh: "k", Auth: "a",
	})
	require.NoError(t, err)
	require.Equal(t, notifier.ChannelPush, push.Channel)
	require.Contains(t, f.logs.String(), "action=test_send")

	for name, request := range map[string]notifier.TestSendRequest{
		"unknown application": {Application: "nope", Channel: notifier.ChannelEmail, Recipient: "me@example.com"},
		"bad address":         {Application: "finance", Channel: notifier.ChannelEmail, Recipient: "not an address"},
		"no email channel":    {Application: "gym", Channel: notifier.ChannelPush, Recipient: "https://p.example.com"},
		"http endpoint":       {Application: "finance", Channel: notifier.ChannelPush, Recipient: "http://p.example.com", P256dh: "k", Auth: "a"},
		"missing keys":        {Application: "finance", Channel: notifier.ChannelPush, Recipient: "https://p.example.com"},
		"unknown channel":     {Application: "finance", Channel: "sms", Recipient: "1"},
	} {
		_, err = f.console.TestSend(t.Context(), "op-1", request)
		require.Error(t, err, name)
	}
	_, err = f.console.TestSend(t.Context(), "", notifier.TestSendRequest{Application: "finance", Channel: notifier.ChannelEmail, Recipient: "me@example.com"})
	require.Equal(t, corekit.KindInvalid, kindOf(err))
}

func TestConsoleHealthGradesEveryDependency(t *testing.T) {
	t.Parallel()

	f := newConsoleFixture(t, fakeProbe{name: "smtp"}, fakeProbe{name: "identity_jwks", err: errors.New("jwks is unreachable")})
	_, err := f.runOnce(t, f.worker)
	require.NoError(t, err)

	report := f.console.Health(t.Context())
	byName := make(map[string]notifier.HealthCheck, len(report.Checks))
	for _, check := range report.Checks {
		byName[check.Name] = check
	}
	require.Equal(t, notifier.HealthOK, byName["database"].Status)
	require.Equal(t, notifier.HealthOK, byName["worker"].Status)
	require.Equal(t, notifier.HealthOK, byName["smtp"].Status)
	require.Equal(t, notifier.HealthFail, byName["identity_jwks"].Status)
	require.Equal(t, "jwks is unreachable", byName["identity_jwks"].Detail)
	require.Equal(t, notifier.HealthOK, byName["oldest_job"].Status)
	require.Equal(t, notifier.HealthFail, report.Status, "the worst check wins")

	// A stale worker fails, and a waiting job grades by age.
	f.queued(t, "finance", "k1", f.now)
	f.now = f.now.Add(10 * time.Minute)
	report = f.console.Health(t.Context())
	byName = map[string]notifier.HealthCheck{}
	for _, check := range report.Checks {
		byName[check.Name] = check
	}
	require.Equal(t, notifier.HealthFail, byName["worker"].Status)
	require.Equal(t, notifier.HealthWarn, byName["oldest_job"].Status)
}

func TestConsoleExportIsBoundedAndNeutralisesFormulas(t *testing.T) {
	t.Parallel()

	f := newConsoleFixture(t)
	_, err := f.service.SendEmail(t.Context(), "finance", "=HYPERLINK(1)", notifier.EmailMessage{Recipient: "+evil@example.com"})
	require.NoError(t, err)

	var out bytes.Buffer
	result, err := f.console.ExportDeliveriesCSV(t.Context(), &out, notifier.AdminFilter{Application: "finance"}, 0)
	require.NoError(t, err)
	require.Equal(t, notifier.ExportResult{Rows: 1}, result)

	rows, err := csv.NewReader(&out).ReadAll()
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.Equal(t, "id", rows[0][0])
	require.Equal(t, "'+evil@example.com", rows[1][4])
	require.Equal(t, "'=HYPERLINK(1)", rows[1][7])
	require.NotContains(t, out.String(), "there", "no body column")
}

func TestConsoleExportStopsAtTheRowCap(t *testing.T) {
	t.Parallel()

	f := newConsoleFixture(t)
	for i := range notifier.MaxExportRows + 5 {
		id, err := uuid.NewV7()
		require.NoError(t, err)
		_, err = f.repo.Enqueue(t.Context(), notifier.Delivery{ //nolint:exhaustruct // the rest is not under test
			ID: id.String(), Application: "finance", Channel: notifier.ChannelEmail, Recipient: "p@example.com",
			Status: notifier.StatusQueued, IdempotencyKey: fmt.Sprintf("k%d", i), CreatedAt: f.now,
		}, notifier.Payload{})
		require.NoError(t, err)
	}

	var out bytes.Buffer
	result, err := f.console.ExportDeliveriesCSV(t.Context(), &out, notifier.AdminFilter{}, 0)
	require.NoError(t, err)
	require.Equal(t, notifier.MaxExportRows, result.Rows)
	require.True(t, result.Truncated)
}

func TestConsoleQueueHistoryKeepsTheLatestSamples(t *testing.T) {
	t.Parallel()

	f := newConsoleFixture(t)
	start := f.now
	for i := range 5 {
		f.send(t, fmt.Sprintf("k%d", i))
		f.now = start.Add(time.Duration(i) * time.Minute)
		require.NoError(t, f.console.SampleQueue(t.Context()))
	}

	samples := f.console.QueueHistorySince(start)
	require.Len(t, samples, 3, "the history keeps its capacity")
	require.Equal(t, 3, samples[0].Waiting)
	require.Equal(t, 5, samples[2].Waiting)
	require.Len(t, f.console.QueueHistorySince(start.Add(3*time.Minute)), 2)
}

func TestDomainWatchChecksEveryEmailApplicationAndKeepsTheResult(t *testing.T) {
	t.Parallel()

	f := newConsoleFixture(t)
	f.resolver.records["example.com"] = []string{"v=spf1 include:_spf.example.net -all"}
	f.resolver.records["s1._domainkey.example.com"] = []string{"v=DKIM1; k=rsa; p=MIGf"}
	f.resolver.records["_dmarc.example.com"] = []string{"v=DMARC1; p=reject; rua=mailto:d@example.com"}

	// One pass: the interval is long, the context ends the run.
	pass := func() {
		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		defer cancel()
		f.console.RunDomainWatch(ctx, time.Hour)
	}
	pass()

	reports, err := f.console.DomainReports(t.Context())
	require.NoError(t, err)
	require.Len(t, reports, 2, "every application with an email channel is checked")
	require.Equal(t, notifier.CheckPass, reports["finance"].Worst())
	require.Equal(t, notifier.CheckFail, reports["gym"].Worst(), "gym publishes nothing")
	require.Contains(t, f.logs.String(), "sender domain check failing")

	// The records break: the next pass notices and says what changed.
	f.resolver.records["_dmarc.example.com"] = nil
	pass()
	require.Contains(t, f.logs.String(), "sender domain check changed")
	reports, err = f.console.DomainReports(t.Context())
	require.NoError(t, err)
	require.Equal(t, notifier.CheckFail, reports["finance"].Worst())
}

func TestAnOnDemandCheckIsStoredToo(t *testing.T) {
	t.Parallel()

	f := newConsoleFixture(t)
	f.resolver.records["example.com"] = []string{"v=spf1 -all"}

	_, err := f.console.CheckDomain(t.Context(), "finance")
	require.NoError(t, err)

	reports, err := f.console.DomainReports(t.Context())
	require.NoError(t, err)
	require.Contains(t, reports, "finance")
	require.NotContains(t, reports, "gym")
}

func TestAReportsWorstVerdictIsFailThenWarnThenPass(t *testing.T) {
	t.Parallel()

	check := func(result notifier.CheckResult) notifier.DomainCheck { return notifier.DomainCheck{Result: result} } //nolint:exhaustruct // only the result matters
	require.Equal(t, notifier.CheckResult(""), notifier.DomainReport{}.Worst())
	require.Equal(t, notifier.CheckPass, notifier.DomainReport{Checks: []notifier.DomainCheck{check(notifier.CheckPass)}}.Worst())
	require.Equal(t, notifier.CheckWarn, notifier.DomainReport{Checks: []notifier.DomainCheck{check(notifier.CheckPass), check(notifier.CheckWarn)}}.Worst())
	require.Equal(t, notifier.CheckFail, notifier.DomainReport{Checks: []notifier.DomainCheck{check(notifier.CheckWarn), check(notifier.CheckFail), check(notifier.CheckPass)}}.Worst())
}
