package health_test

import (
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"go.ralvarez.dev/notifier/health"
)

func TestDialProbe(t *testing.T) {
	t.Parallel()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := listener.Addr().String()

	require.NoError(t, health.NewDial("smtp", address).Check(t.Context()))
	require.NoError(t, listener.Close())
	require.Error(t, health.NewDial("smtp", address).Check(t.Context()))
	require.Equal(t, "smtp", health.NewDial("smtp", address).Name())
}

func TestHTTPProbe(t *testing.T) {
	t.Parallel()

	status := http.StatusOK
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
	}))
	t.Cleanup(server.Close)

	probe := health.NewHTTP("identity_jwks", server.URL, nil)
	require.NoError(t, probe.Check(t.Context()))

	status = http.StatusInternalServerError
	require.ErrorContains(t, probe.Check(t.Context()), "status 500")

	server.Close()
	require.Error(t, probe.Check(t.Context()))
}
