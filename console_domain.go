package notifier

import (
	"context"
	"net/mail"
	"strings"
	"time"
)

// CheckDomain runs the SPF, DKIM and DMARC checks for the application's sender
// domain with DNS TXT lookups, each bounded by a timeout.
func (c *Console) CheckDomain(ctx context.Context, name string) (DomainReport, error) {
	info, err := c.app(name)
	if err != nil {
		return DomainReport{}, err
	}
	if info.Email == nil {
		return DomainReport{}, invalid("application has no email channel")
	}

	address, err := mail.ParseAddress(info.Email.From)
	if err != nil {
		return DomainReport{}, invalid("application sender address is invalid")
	}
	_, domain, _ := strings.Cut(address.Address, "@")

	report := DomainReport{
		Domain:    domain,
		CheckedAt: c.cfg.Now(),
		Checks:    checkDomain(ctx, c.cfg.Resolver, domain, info.Email.DKIMSelector),
	}
	c.keepDomainReport(ctx, name, report)

	return report, nil
}

// keepDomainReport stores the check so every replica and the next restart see it, and tells
// the metrics hook. A failed save is logged, never returned: the operator still gets the answer.
func (c *Console) keepDomainReport(ctx context.Context, application string, report DomainReport) {
	if err := c.cfg.Store.SaveDomainReport(ctx, application, report); err != nil {
		c.cfg.Logger.WarnContext(ctx, "sender domain check not stored", "application", application, "error", err)
	}
	if c.cfg.OnDomainReport != nil {
		c.cfg.OnDomainReport(application, report)
	}
}

// DomainReports returns the last sender-domain check of every application that has one.
func (c *Console) DomainReports(ctx context.Context) (map[string]DomainReport, error) {
	return c.cfg.Store.DomainReports(ctx)
}

// RunDomainWatch checks every email application's sender domain now and then every interval
// until ctx ends, so a broken SPF, DKIM or DMARC record is noticed without anyone opening the
// screen. Run it on one replica at a time.
func (c *Console) RunDomainWatch(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		c.watchDomains(ctx)

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// watchDomains runs one pass of the scheduled check and logs what changed.
func (c *Console) watchDomains(ctx context.Context) {
	previous, err := c.cfg.Store.DomainReports(ctx)
	if err != nil {
		c.cfg.Logger.WarnContext(ctx, "sender domain checks unreadable", "error", err)
		previous = nil
	}

	for _, info := range c.cfg.Catalog.Applications() {
		if info.Email == nil || ctx.Err() != nil {
			continue
		}
		report, checkErr := c.CheckDomain(ctx, info.Name)
		if checkErr != nil {
			c.cfg.Logger.WarnContext(ctx, "sender domain check could not run", "application", info.Name, "error", checkErr)

			continue
		}

		before := previous[info.Name].Worst()
		switch now := report.Worst(); {
		case before != "" && before != now:
			c.cfg.Logger.WarnContext(ctx, "sender domain check changed",
				"application", info.Name, "domain", report.Domain, "from", string(before), "to", string(now))
		case now == CheckFail:
			c.cfg.Logger.WarnContext(ctx, "sender domain check failing", "application", info.Name, "domain", report.Domain)
		}
	}
}
