// Package health holds the dependency probes behind the operator console's
// health view: a TCP dial (the SMTP relay) and an HTTP GET (the identity JWKS).
// They implement notifier.Probe; errors carry no credentials.
package health

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"go.ralvarez.dev/notifier"
)

// Probes are the notifier's outbound dependency checks.
var (
	_ notifier.Probe = (*Dial)(nil)
	_ notifier.Probe = (*HTTP)(nil)
)

// Dial checks that a TCP address accepts connections.
type Dial struct {
	name    string
	address string
}

// NewDial returns a probe named name that dials address (host:port).
func NewDial(name, address string) *Dial {
	return &Dial{name: name, address: address}
}

// Name returns the probe's name.
func (d *Dial) Name() string {
	return d.name
}

// Check dials the address and closes the connection; ctx bounds the dial.
func (d *Dial) Check(ctx context.Context) error {
	var dialer net.Dialer

	conn, err := dialer.DialContext(ctx, "tcp", d.address)
	if err != nil {
		return fmt.Errorf("cannot connect to %s: %w", d.address, errors.Unwrap(err))
	}

	if err = conn.Close(); err != nil {
		return fmt.Errorf("close connection to %s: %w", d.address, err)
	}

	return nil
}

// HTTP checks that a URL answers a GET with a 2xx status.
type HTTP struct {
	client *http.Client
	name   string
	url    string
}

// NewHTTP returns a probe named name that GETs url. client nil means a client
// with a 5 second timeout.
func NewHTTP(name, url string, client *http.Client) *HTTP {
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second} //nolint:mnd // a probe must not hang
	}

	return &HTTP{name: name, url: url, client: client}
}

// Name returns the probe's name.
func (h *HTTP) Name() string {
	return h.name
}

// Check GETs the URL; anything but a 2xx answer is an error.
func (h *HTTP) Check(ctx context.Context) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, h.url, http.NoBody)
	if err != nil {
		return errors.New("probe url is invalid")
	}

	response, err := h.client.Do(request)
	if err != nil {
		return fmt.Errorf("%s is unreachable", h.name)
	}
	defer func() { _ = response.Body.Close() }()

	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("%s answered status %d", h.name, response.StatusCode)
	}

	return nil
}
