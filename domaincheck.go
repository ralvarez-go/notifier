package notifier

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"time"
)

// domainLookupTimeout bounds each DNS lookup of a sender-domain check.
const domainLookupTimeout = 4 * time.Second

// CheckResult is the verdict of one sender-domain check.
type CheckResult string

const (
	// CheckPass means the record is present and strict enough.
	CheckPass CheckResult = "pass"
	// CheckWarn means the record is present but weak, or could not be read.
	CheckWarn CheckResult = "warn"
	// CheckFail means the record is missing or invalid.
	CheckFail CheckResult = "fail"
)

// Sender-domain check kinds.
const (
	CheckSPF   = "spf"
	CheckDKIM  = "dkim"
	CheckDMARC = "dmarc"
)

// Resolver looks up TXT records. *net.Resolver satisfies it; tests inject a fake.
type Resolver interface {
	// LookupTXT returns the TXT records at name, one string per record.
	LookupTXT(ctx context.Context, name string) ([]string, error)
}

// DomainCheck is the result of one check.
type DomainCheck struct {
	// Kind is CheckSPF, CheckDKIM or CheckDMARC.
	Kind string
	// Name is the DNS name that was queried.
	Name   string
	Result CheckResult
	// Record is the record found, if any.
	Record string
	// Detail says why the result is what it is.
	Detail string
}

// DomainReport is the SPF, DKIM and DMARC verdicts for a sender domain.
type DomainReport struct {
	CheckedAt time.Time
	Domain    string
	Checks    []DomainCheck
}

// Worst is the worst verdict of the report's checks: fail, then warn, then pass; empty when
// the report has no checks.
func (r DomainReport) Worst() CheckResult {
	worst := CheckResult("")
	for _, check := range r.Checks {
		switch {
		case check.Result == CheckFail:
			return CheckFail
		case check.Result == CheckWarn:
			worst = CheckWarn
		case worst == "":
			worst = check.Result
		}
	}

	return worst
}

// checkDomain runs the three checks concurrently, each with its own timeout.
func checkDomain(ctx context.Context, resolver Resolver, domain, selector string) []DomainCheck {
	checks := make([]DomainCheck, 3) //nolint:mnd // spf, dkim, dmarc
	var wg sync.WaitGroup

	run := func(i int, check func(context.Context) DomainCheck) {
		wg.Go(func() {
			lookupCtx, cancel := context.WithTimeout(ctx, domainLookupTimeout)
			defer cancel()

			checks[i] = check(lookupCtx)
		})
	}
	run(0, func(c context.Context) DomainCheck { return checkSPF(c, resolver, domain) })
	run(1, func(c context.Context) DomainCheck { return checkDKIM(c, resolver, domain, selector) })
	run(2, func(c context.Context) DomainCheck { return checkDMARC(c, resolver, domain) })
	wg.Wait()

	return checks
}

// lookup returns the TXT records at name, each record's strings joined. A name
// that does not exist is no records and no error.
func lookup(ctx context.Context, resolver Resolver, name string) ([]string, error) {
	records, err := resolver.LookupTXT(ctx, name)
	if err != nil {
		if dnsErr, ok := errors.AsType[*net.DNSError](err); ok && dnsErr.IsNotFound {
			return nil, nil
		}

		return nil, err
	}

	return records, nil
}

// lookupFailed is the verdict when DNS could not answer: not a pass, not proof of
// a missing record.
func lookupFailed(kind, name string, err error) DomainCheck {
	detail := "dns lookup failed"
	if errors.Is(err, context.DeadlineExceeded) {
		detail = "dns lookup timed out"
	}

	return DomainCheck{Kind: kind, Name: name, Result: CheckWarn, Detail: detail}
}

// withPrefix keeps the records that start with prefix, ignoring case.
func withPrefix(records []string, prefix string) []string {
	var out []string
	for _, record := range records {
		if strings.HasPrefix(strings.ToLower(strings.TrimSpace(record)), prefix) {
			out = append(out, record)
		}
	}

	return out
}

// checkSPF wants exactly one v=spf1 record that ends in a restrictive all.
func checkSPF(ctx context.Context, resolver Resolver, domain string) DomainCheck {
	records, err := lookup(ctx, resolver, domain)
	if err != nil {
		return lookupFailed(CheckSPF, domain, err)
	}
	found := withPrefix(records, "v=spf1")
	result := DomainCheck{Kind: CheckSPF, Name: domain}

	switch {
	case len(found) == 0:
		result.Result, result.Detail = CheckFail, "no SPF record"
	case len(found) > 1:
		result.Result, result.Record, result.Detail = CheckFail, found[0], "more than one SPF record"
	default:
		result.Record = found[0]
		result.Result, result.Detail = spfVerdict(found[0])
	}

	return result
}

// spfVerdict grades the qualifier of the record's all mechanism.
func spfVerdict(record string) (CheckResult, string) {
	for field := range strings.FieldsSeq(strings.ToLower(record)) {
		switch field {
		case "-all":
			return CheckPass, "hard fail for other senders"
		case "~all":
			return CheckPass, "soft fail for other senders"
		case "?all":
			return CheckWarn, "neutral for other senders"
		case "all", "+all":
			return CheckFail, "allows any sender"
		}
	}

	return CheckWarn, "no all mechanism"
}

// checkDKIM looks up the selector's key; without a selector it cannot check.
func checkDKIM(ctx context.Context, resolver Resolver, domain, selector string) DomainCheck {
	if selector == "" {
		return DomainCheck{
			Kind: CheckDKIM, Result: CheckWarn, Detail: "no dkim_selector configured for the application",
		}
	}

	name := selector + "._domainkey." + domain
	records, err := lookup(ctx, resolver, name)
	if err != nil {
		return lookupFailed(CheckDKIM, name, err)
	}
	found := withPrefix(records, "v=dkim1")
	if len(found) == 0 {
		return DomainCheck{Kind: CheckDKIM, Name: name, Result: CheckFail, Detail: "no DKIM record for the selector"}
	}

	result := DomainCheck{Kind: CheckDKIM, Name: name, Record: found[0], Result: CheckPass, Detail: "key published"}
	if tagValue(found[0], "p") == "" {
		result.Result, result.Detail = CheckFail, "key is empty (revoked)"
	}

	return result
}

// checkDMARC wants a v=DMARC1 record whose policy is quarantine or reject.
func checkDMARC(ctx context.Context, resolver Resolver, domain string) DomainCheck {
	name := "_dmarc." + domain
	records, err := lookup(ctx, resolver, name)
	if err != nil {
		return lookupFailed(CheckDMARC, name, err)
	}
	found := withPrefix(records, "v=dmarc1")
	if len(found) == 0 {
		return DomainCheck{Kind: CheckDMARC, Name: name, Result: CheckFail, Detail: "no DMARC record"}
	}

	result := DomainCheck{Kind: CheckDMARC, Name: name, Record: found[0]}
	switch strings.ToLower(tagValue(found[0], "p")) {
	case "reject", "quarantine":
		result.Result, result.Detail = CheckPass, "policy enforces"
	case "none":
		result.Result, result.Detail = CheckWarn, "policy is monitor-only"
	default:
		result.Result, result.Detail = CheckFail, "record has no valid policy"
	}

	return result
}

// tagValue returns the value of a tag in a "k=v; k=v" record, or "".
func tagValue(record, tag string) string {
	for part := range strings.SplitSeq(record, ";") {
		key, value, ok := strings.Cut(strings.TrimSpace(part), "=")
		if ok && strings.EqualFold(strings.TrimSpace(key), tag) {
			return strings.TrimSpace(value)
		}
	}

	return ""
}
