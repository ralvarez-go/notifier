package notifier

import (
	"context"
	"time"
)

// ApplicationDetail is an application's configuration next to how it has been
// doing.
type ApplicationDetail struct {
	Recent []Delivery
	Info   AppInfo
	// Stats covers the last 7 days.
	Stats ApplicationStats
}

// Applications lists the configured applications.
func (c *Console) Applications() []AppInfo {
	return c.cfg.Catalog.Applications()
}

// Application returns one configured application with its recent deliveries and
// 7-day statistics, or a KindNotFound error.
func (c *Console) Application(ctx context.Context, name string) (ApplicationDetail, error) {
	info, err := c.app(name)
	if err != nil {
		return ApplicationDetail{}, err
	}

	since := dayStart(c.cfg.Now()).AddDate(0, 0, -(applicationDetailDays - 1))
	stats, err := c.cfg.Store.ApplicationStats(ctx, name, since)
	if err != nil {
		return ApplicationDetail{}, err
	}
	recent, err := c.cfg.Inspector.ListAll(ctx, AdminFilter{Application: name}, Page{Size: recentDeliveries})
	if err != nil {
		return ApplicationDetail{}, err
	}

	return ApplicationDetail{Info: info, Stats: stats, Recent: recent.Deliveries}, nil
}

// usageRead is one usage window Limits reads into a field.
type usageRead struct {
	into    *int
	channel Channel
	since   time.Time
}

// Limits returns the application's rate limits with what it has sent in the
// current UTC minute and day: the same windows the worker enforces.
func (c *Console) Limits(ctx context.Context, name string) (LimitUsage, error) {
	info, err := c.app(name)
	if err != nil {
		return LimitUsage{}, err
	}
	now := c.cfg.Now()
	usage := LimitUsage{Limits: info.Limits}

	for _, read := range []usageRead{
		{&usage.EmailThisMinute, ChannelEmail, minuteStart(now)},
		{&usage.PushThisMinute, ChannelPush, minuteStart(now)},
		{&usage.EmailToday, ChannelEmail, dayStart(now)},
	} {
		n, err := c.cfg.Usage.SentSince(ctx, name, read.channel, read.since)
		if err != nil {
			return LimitUsage{}, err
		}
		*read.into = n
	}

	return usage, nil
}
