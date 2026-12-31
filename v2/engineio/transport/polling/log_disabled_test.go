package polling

import (
	"io"
	"log/slog"
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"
)

// disableLog turns the level of slog.Default, where the fallback logger of a new connection
// writes, off until the end of the test.
func disableLog(tb testing.TB) {
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError})))
	tb.Cleanup(func() { slog.SetDefault(prev) })
}

// TestInstanceLoggerDisabledNoAlloc: the records of a client's failures cost no allocation while
// their level is off. Not parallel: it sets slog.Default.
func TestInstanceLoggerDisabledNoAlloc(t *testing.T) {
	disableLog(t)
	conn, err := Default.Dial(&url.URL{Scheme: "http", Host: "host"}, nil)
	require.NoError(t, err)
	cl := conn.(*clientConn)
	failed := closing{errPollOverlap, discarded{errPollOverlap, errPollOverlap}}
	require.Zero(t, testing.AllocsPerRun(100, func() { cl.logClosing(failed) }))
}
