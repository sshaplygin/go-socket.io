package engineio

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

// TestOptionsLoggerWrapped checks that Options.Logger is passed through
// logger.Wrap: with logger.Level at debug, a debug record is enabled even
// though the application's handler is at ERROR. A nil Logger falls back to
// logger.Log.
func TestOptionsLoggerWrapped(t *testing.T) {
	prev := logger.Level.Level()
	logger.Level.Set(slog.LevelDebug)
	t.Cleanup(func() { logger.Level.Set(prev) })

	app := slog.New(slog.NewTextHandler(&bytes.Buffer{}, &slog.HandlerOptions{Level: slog.LevelError}))
	opts := &Options{Logger: app}
	require.True(t, opts.getLogger().Enabled(context.Background(), slog.LevelDebug))

	var nilOpts *Options
	require.Same(t, logger.Log, nilOpts.getLogger())
	require.Same(t, logger.Log, (&Options{}).getLogger())
}

// TestDefaultReadBuffer: a server without Options.Transports reads websocket connections
// through a buffer of 4 KiB and leaves websocket.Default without one. A ReadBufferSize of
// websocket.Default and the transports of the application keep their value, zero included.
// Not parallel: it sets websocket.Default.ReadBufferSize.
func TestDefaultReadBuffer(t *testing.T) {
	size := func(opts *Options) int {
		srv := NewServer(opts)
		t.Cleanup(func() { _ = srv.Close() })
		tr, ok := srv.transports.Get("websocket")
		require.True(t, ok)
		return tr.(*websocket.Transport).ReadBufferSize
	}
	require.Equal(t, 4096, size(nil))
	require.Equal(t, 4096, size(&Options{Transports: []transport.Transport{}}))
	require.Zero(t, websocket.Default.ReadBufferSize)
	require.Zero(t, size(&Options{Transports: []transport.Transport{websocket.Default}}))
	require.Zero(t, size(&Options{Transports: []transport.Transport{&websocket.Transport{}}}))

	t.Cleanup(func() { websocket.Default.ReadBufferSize = 0 })
	websocket.Default.ReadBufferSize = 512
	require.Equal(t, 512, size(nil))
}

// TestHeartbeatOptions: Normalize rejects a negative PingInterval or PingTimeout, and NewServer
// treats it as zero, 20 s and 60 s: the OPEN packet never has a value below zero, with which no
// client can stay connected.
func TestHeartbeatOptions(t *testing.T) {
	for _, o := range []Options{{PingInterval: -1}, {PingTimeout: -time.Second}, {PingInterval: -time.Second, PingTimeout: -1}} {
		_, err := o.Normalize()
		require.Error(t, err)

		srv := NewServer(&o)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/?EIO=4&transport=polling", nil))
		require.NoError(t, srv.Close())
		require.Equal(t, http.StatusOK, w.Code)
		require.Contains(t, w.Body.String(), `"pingInterval":20000,"pingTimeout":60000`)
	}
	valid := Options{PingInterval: time.Second, PingTimeout: time.Second}
	got, err := valid.Normalize()
	require.NoError(t, err)
	require.Equal(t, valid, got)
}
