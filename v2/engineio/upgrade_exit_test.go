package engineio_test

import (
	"context"
	"log/slog"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
)

// exitingHandler is a log handler that ends the goroutine of the first record with its message.
type exitingHandler struct {
	message string
	calls   *atomic.Int32
}

func (exitingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h exitingHandler) WithAttrs([]slog.Attr) slog.Handler     { return h }
func (h exitingHandler) WithGroup(string) slog.Handler          { return h }
func (h exitingHandler) Handle(_ context.Context, r slog.Record) error {
	if r.Message == h.message && h.calls.Add(1) == 1 {
		runtime.Goexit()
	}
	return nil
}

// TestUpgradeGoroutineExits: a log handler that ends the goroutine of an upgrade in a record of
// that upgrade leaves it not without its end. UpgradeEnd is called with a failure, and the close of
// the session, which Engine.IO reports after the upgrade, is reported.
func TestUpgradeGoroutineExits(t *testing.T) {
	var log hookLog
	h := exitingHandler{"engineio: upgrade probe failed", &atomic.Int32{}}
	f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks(), Logger: slog.New(h), PingInterval: time.Hour})
	conn := f.openPolling(t)
	ws, err := f.dial(t, conn.ID(), nil)
	require.NoError(t, err)
	require.NoError(t, ws.Close()) // before its probe
	require.Equal(t, "error", log.wait(t, "UpgradeEnd", 1)[0].result)
	require.EqualValues(t, 1, h.calls.Load())
	require.NoError(t, conn.Close())
	require.Len(t, log.find("SessionClose"), 1, "at the return of Close")
	log.requirePaired(t)
}
