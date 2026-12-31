package session

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
)

// hookHandler is a log handler that calls onRecord for each record and onWith for each
// WithAttrs, as application code can.
type hookHandler struct {
	mu       *sync.Mutex
	msgs     *[]string
	before   func(msg string) // before the handler keeps the record
	onRecord func(msg string)
	onWith   func()
}

func (h *hookHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *hookHandler) Handle(_ context.Context, r slog.Record) error {
	h.before(r.Message)
	h.mu.Lock()
	*h.msgs = append(*h.msgs, r.Message)
	h.mu.Unlock()
	h.onRecord(r.Message)
	return nil
}
func (h *hookHandler) WithAttrs([]slog.Attr) slog.Handler { h.onWith(); return h }
func (h *hookHandler) WithGroup(string) slog.Handler      { return h }

func (h *hookHandler) records() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), *h.msgs...)
}

func newHookHandler() *hookHandler {
	return &hookHandler{
		mu: new(sync.Mutex), msgs: new([]string),
		before: func(string) {}, onRecord: func(string) {}, onWith: func() {},
	}
}

// returns fails the test when f does not return in time.
func returns(t *testing.T, what string, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { defer close(done); f() }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("%s did not return", what)
	}
}

// TestInstanceLoggerOpenRecord closes a session while its open record is written, from the
// handler itself and from another goroutine that the handler waits for, before and after the
// handler has kept the record. Neither blocks, and the close record follows the open record.
func TestInstanceLoggerOpenRecord(t *testing.T) {
	for _, tc := range []struct {
		name  string
		close func(s *Session)
	}{
		{"handler", func(s *Session) { _ = s.Close() }},
		{"other goroutine", func(s *Session) {
			done := make(chan struct{})
			go func() { defer close(done); _ = s.Close() }()
			<-done
		}},
	} {
		for _, before := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, before %v", tc.name, before), func(t *testing.T) {
				var s *Session
				h := newHookHandler()
				hook := func(msg string) {
					if msg == "engineio: session open" {
						tc.close(s)
					}
				}
				if before {
					h.before = hook
				} else {
					h.onRecord = hook
				}
				s, err := New(newPeerConn(), "sid1", "websocket", transport.ConnParameters{PingInterval: time.Hour, PingTimeout: time.Hour}, slog.New(h))
				require.NoError(t, err)
				logged(s, h)
				returns(t, "InitSession", func() { _ = s.InitSession() })
				require.Equal(t, []string{"engineio: session open", "engineio: session close"}, h.records())
				require.Equal(t, "forced close", s.CloseReason())
				require.False(t, s.pingTimer.Stop(), "the heartbeat still runs")
			})
		}
	}
}

// switchTo switches s to conn on the websocket transport, as an upgrade does.
func switchTo(s *Session, conn transport.Conn) bool {
	return s.switchTransport("websocket", conn, s.baseLog.With("transport", "websocket"))
}

// TestInstanceLoggerUpgrade: the handler that derives the logger of the new transport can call
// the session, and the old connection still serves the session then. When the handler blocks
// longer than the window of the upgrade, the session stays on that connection.
func TestInstanceLoggerUpgrade(t *testing.T) {
	for _, blocks := range []bool{false, true} {
		t.Run(map[bool]string{false: "returns", true: "blocks"}[blocks], func(t *testing.T) {
			h := newHookHandler()
			old := pausablePeer{newPeerConn()}
			s, err := New(old, "sid1", "polling", transport.ConnParameters{PingInterval: time.Hour, PingTimeout: time.Hour}, slog.New(h))
			require.NoError(t, err)
			defer func() { _ = s.Close() }()
			next, paused := newPeerConn(), make(chan int, 1)
			h.onWith = func() {
				_ = s.Transport()
				old.mu.Lock()
				paused <- old.paused
				old.mu.Unlock()
				if blocks {
					<-next.done // the window expires
				}
			}
			require.True(t, s.reserveUpgrade(map[bool]time.Duration{false: time.Minute, true: 500 * time.Millisecond}[blocks]))
			returns(t, "the upgrade", func() {
				done := make(chan struct{})
				go func() { defer close(done); s.upgrading("websocket", next) }()
				probe(t, next)
				next.send(t, packet.UPGRADE)
				<-done
			})
			select { // the handler has run when the upgrade returns, or it never will
			case n := <-paused:
				require.Zero(t, n, "the old connection is paused while the handler runs")
			default:
				t.Fatal("no call of the handler: the window of the upgrade passed before the UPGRADE packet came")
			}
			require.Equal(t, map[bool]string{false: "websocket", true: "polling"}[blocks], s.Transport())
			if blocks {
				require.Zero(t, old.paused)
			}
		})
	}
}

// quietConn is a connection that accepts every packet and allocates nothing.
type quietConn struct{ failingConn }

func (quietConn) NextWriter(frame.Type, packet.Type) (io.WriteCloser, error) {
	return quietWriter{}, nil
}

type quietWriter struct{}

func (quietWriter) Write(p []byte) (int, error) { return len(p), nil }
func (quietWriter) Close() error                { return nil }

func newDisabledSession(tb testing.TB) *Session {
	log := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
	s, err := New(quietConn{}, "sid1", "websocket", transport.ConnParameters{PingInterval: time.Hour, PingTimeout: time.Hour}, log)
	if err != nil {
		tb.Fatal(err)
	}
	return s
}

// TestInstanceLoggerDisabledNoAlloc: the record of a failure costs no allocation while its level
// is off.
func TestInstanceLoggerDisabledNoAlloc(t *testing.T) {
	s := newDisabledSession(t)
	require.Zero(t, testing.AllocsPerRun(100, func() { s.logger().Debug("engineio: close reader failed", "err", errWriteFailed) }))
	require.NoError(t, s.Close())
}

// BenchmarkLogDisabled opens and closes a session whose logger has DEBUG off. The allocations are
// those of the session, its logger and its timer.
func BenchmarkLogDisabled(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		s := newDisabledSession(b)
		if err := s.InitSession(); err != nil {
			b.Fatal(err)
		}
		if err := s.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
