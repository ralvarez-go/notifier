package notifier

import (
	"slices"
	"strings"
	"time"
)

// SMTPInfo is the mail relay an application's email goes through, without
// credentials.
type SMTPInfo struct {
	Host string
	// TLS is the configured mode: auto, starttls, implicit or none.
	TLS  string
	Port int
}

// EmailInfo is an application's email identity from the apps file.
type EmailInfo struct {
	From    string
	ReplyTo string
	// DKIMSelector is the optional selector the DKIM check looks up.
	DKIMSelector string
	// Source is where the sender settings (From, ReplyTo, DKIMSelector) come from.
	Source    SenderSource
	UpdatedAt time.Time
	UpdatedBy string
	Transport SMTPInfo
}

// PushInfo is an application's web push identity from the apps file. The private
// key is never carried.
type PushInfo struct {
	Subscriber string
	// PublicKeyFingerprint identifies the VAPID public key without printing it.
	PublicKeyFingerprint string
	AllowedHosts         []string
}

// AppInfo is one application as the apps file configures it. It holds no secret.
type AppInfo struct {
	Email  *EmailInfo
	Push   *PushInfo
	Name   string
	Limits RateLimits
}

// Catalog lists the configured applications.
type Catalog interface {
	// Applications returns every configured application ordered by name.
	Applications() []AppInfo
	// Application returns one configured application by name.
	Application(name string) (AppInfo, bool)
}

// StaticCatalog is a Catalog over a fixed list, built once from the apps file.
type StaticCatalog struct {
	byName map[string]AppInfo
	apps   []AppInfo
}

// StaticCatalog is also the source of the worker's rate limits.
var _ Catalog = (*StaticCatalog)(nil)

// NewStaticCatalog returns a catalog over apps.
func NewStaticCatalog(apps []AppInfo) *StaticCatalog {
	sorted := slices.Clone(apps)
	slices.SortFunc(sorted, func(a, b AppInfo) int { return strings.Compare(a.Name, b.Name) })

	byName := make(map[string]AppInfo, len(sorted))
	for _, app := range sorted {
		byName[app.Name] = app
	}

	return &StaticCatalog{apps: sorted, byName: byName}
}

// Applications returns every configured application ordered by name.
func (c *StaticCatalog) Applications() []AppInfo {
	return slices.Clone(c.apps)
}

// Application returns one configured application by name.
func (c *StaticCatalog) Application(name string) (AppInfo, bool) {
	app, ok := c.byName[name]

	return app, ok
}

// Limits returns an application's rate limits; zero (unlimited) when it is not
// configured. Pass it as WorkerConfig.Limits.
func (c *StaticCatalog) Limits(application string) RateLimits {
	return c.byName[application].Limits
}
