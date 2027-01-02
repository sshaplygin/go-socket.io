package session

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal/logtest"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal/wallstep"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
)

// TestSessionHeartbeatSetsNoWriteDeadline: the heartbeat moves the read deadline of the
// connection, at the handshake, at each PING and after each PONG, and never its write
// deadline: the session sets no write deadline, and writes are bounded by the transport's
// WriteTimeout.
func TestSessionHeartbeatSetsNoWriteDeadline(t *testing.T) {
	conn := newPeerConn()
	s := openSession(t, conn, 20*time.Millisecond, time.Second, logtest.NewRecorder())
	readUntilError(s)
	require.Equal(t, packet.PING, conn.receive(t).pt)
	conn.send(t, packet.PONG)
	require.Equal(t, packet.PING, conn.receive(t).pt)
	require.NotZero(t, conn.deadline.Load(), "the read deadline is set")
	require.Zero(t, conn.writeDeadlines.Load(), "write deadlines set")
}

// TestSessionDeadlineAfterRestart: when a packet or the switch of an upgrade starts the ping timeout
// again, the read deadline is PingInterval after the new end of the timeout, on the connection that
// the session then has. The clock is that of the bubble; a pause of the code moves both times.
func TestSessionDeadlineAfterRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const interval, timeout, slack = 300 * time.Millisecond, 400 * time.Millisecond, 40 * time.Millisecond
		conn, next := newPeerConn(), newPeerConn()
		s, err := New(pausablePeer{conn}, "sid1", "polling", transport.ConnParameters{
			PingInterval: interval, PingTimeout: timeout,
		}, slog.New(logtest.NewRecorder()))
		require.NoError(t, err)
		require.NoError(t, s.InitSession())
		errs := readUntilError(s)
		defer func() { _, _ = s.Close(), <-errs }()
		require.Equal(t, packet.OPEN, conn.receive(t).pt)
		require.Equal(t, packet.PING, conn.receive(t).pt)
		moved := func(c *peerConn) {
			t.Helper()
			left := time.Until(time.Unix(0, c.deadline.Load()))
			require.InDelta(t, (interval + timeout).Milliseconds(), left.Milliseconds(), float64(slack/time.Millisecond))
		}
		moved(conn)
		time.Sleep(timeout / 2)
		conn.send(t, packet.MESSAGE)
		conn.send(t, packet.MESSAGE) // taken when the reader is done with the first one
		moved(conn)

		done := make(chan struct{})
		go func() { defer close(done); s.upgrading("websocket", next) }()
		probe(t, next)
		time.Sleep(timeout / 2) // after the session has sent its NOOP to the connection that it leaves
		next.send(t, packet.UPGRADE)
		<-done
		moved(next)
	})
}

// slowOpen is a connection whose writes take the time of write. atWrite is the read deadline that it had
// when the last of them began.
type slowOpen struct {
	*peerConn
	write   time.Duration
	atWrite int64
}

func (c *slowOpen) NextWriter(ft frame.Type, pt packet.Type) (io.WriteCloser, error) {
	w, err := c.peerConn.NextWriter(ft, pt)
	return slowWriter{w, c}, err
}

type slowWriter struct {
	io.WriteCloser
	c *slowOpen
}

func (w slowWriter) Close() error {
	w.c.atWrite = w.c.deadline.Load()
	time.Sleep(w.c.write)
	return w.WriteCloser.Close()
}

// TestSessionDeadlineAtOpen: the first read deadline counts from OPEN, not from the creation of the
// session, which a ConnInitor can make much older: before the client can answer OPEN, and again when
// the session is open, from where PingInterval counts.
func TestSessionDeadlineAtOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const interval, timeout, write = 300 * time.Millisecond, 400 * time.Millisecond, 500 * time.Millisecond
		conn := &slowOpen{peerConn: newPeerConn(), write: write}
		s, err := New(conn, "sid1", "polling", transport.ConnParameters{PingInterval: interval, PingTimeout: timeout},
			slog.New(logtest.NewRecorder()))
		require.NoError(t, err)
		defer func() { _ = s.Close() }()
		time.Sleep(10 * time.Second) // the ConnInitor
		near := func(want time.Time, got int64) {
			t.Helper()
			require.InDelta(t, want.UnixMilli(), time.Unix(0, got).UnixMilli(), 40)
		}
		start := time.Now()
		require.NoError(t, s.InitSession())
		near(start.Add(interval+timeout), conn.atWrite)
		near(start.Add(write+interval+timeout), conn.deadline.Load())
	})
}

// TestSessionDeadlineClassification: once the heartbeat's read deadline has passed while
// no PING is outstanding, a failed read closes the session as "ping timeout", also when
// it finds the peer gone, and a failed write as "transport error": a write is bounded by the
// transport, not by the heartbeat.
func TestSessionDeadlineClassification(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		fail         func(t *testing.T, s *Session, conn *peerConn)
	}{
		{"read", "ping timeout", func(t *testing.T, s *Session, conn *peerConn) {
			_ = conn.Close()
			_, _, err := s.NextReader()
			require.Error(t, err)
		}},
		{"read, peer gone", "ping timeout", func(t *testing.T, s *Session, conn *peerConn) {
			s.upgradeLocker.Lock()
			s.conn = gonePeer{conn}
			s.upgradeLocker.Unlock()
			_ = conn.Close()
			_, _, err := s.NextReader()
			require.Error(t, err)
		}},
		{"write", "transport error", func(t *testing.T, s *Session, conn *peerConn) {
			conn.failWrites.Store(true)
			w, err := s.NextWriter(frame.String)
			require.NoError(t, err)
			require.ErrorIs(t, w.Close(), errWriteFailed)
			_ = s.Close()
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const timeout = 10 * time.Millisecond
			rec := logtest.NewRecorder()
			conn := newPeerConn()
			s := openSession(t, conn, time.Hour, timeout, rec)
			s.upgradeLocker.Lock()
			s.pingTimer.Stop() // no PING is sent
			s.params.PingInterval = 0
			s.upgradeLocker.Unlock()
			require.NoError(t, s.setDeadline())
			time.Sleep(2 * timeout) // the read deadline has passed
			tc.fail(t, s, conn)
			require.Equal(t, tc.reason, closeRecord(t, rec)["reason"])
		})
	}
}

// postDeadline is a ResponseWriter that keeps the read deadline of the request.
type postDeadline struct {
	*httptest.ResponseRecorder
	read time.Time
}

func (w *postDeadline) SetReadDeadline(d time.Time) error { w.read = d; return nil }

// TestSessionDeadlineClockStep: a step of the system clock does not move the read deadline of the
// session: neither the reason of a session whose read fails nor the bound of a POST that the server
// gives to the connection of an application.
func TestSessionDeadlineClockStep(t *testing.T) {
	const passed, ahead = -time.Second, time.Hour
	for _, tc := range []struct {
		name       string
		left, step time.Duration
		gone       bool // the peer has closed the connection
		reason     string
	}{
		{"ahead, the clock steps forward", ahead, 3 * time.Hour, false, "transport error"},
		{"ahead, the clock steps forward, peer gone", ahead, 3 * time.Hour, true, "transport close"},
		{"ahead, the clock steps back", ahead, -3 * time.Hour, false, "transport error"},
		{"passed, the clock steps forward", passed, 3 * time.Hour, false, "ping timeout"},
		{"passed, the clock steps back", passed, -3 * time.Hour, false, "ping timeout"},
	} {
		// The deadline of s, set when the clock had not stepped yet.
		set := func(t *testing.T, s *Session) {
			s.upgradeLocker.Lock()
			defer s.upgradeLocker.Unlock()
			s.deadline = wallstep.Before(t, time.Now().Add(tc.left), tc.step)
		}
		t.Run(tc.name+"/reason", func(t *testing.T) {
			rec := logtest.NewRecorder()
			conn := newPeerConn()
			s := openSession(t, conn, time.Hour, time.Hour, rec)
			set(t, s)
			if tc.gone {
				s.upgradeLocker.Lock()
				s.conn = gonePeer{conn}
				s.upgradeLocker.Unlock()
			}
			require.NoError(t, conn.Close())
			_, _, err := s.NextReader()
			require.Error(t, err)
			require.Equal(t, tc.reason, closeRecord(t, rec)["reason"])
		})
		t.Run(tc.name+"/POST", func(t *testing.T) {
			s := newTestSession(t, &handlerConn{}, "app")
			set(t, s)
			w := &postDeadline{ResponseRecorder: httptest.NewRecorder()}
			internal.BoundPost(s, w, httptest.NewRequest(http.MethodPost, "/", strings.NewReader("4a")))
			require.InDelta(t, tc.left, time.Until(w.read), float64(time.Minute))
		})
	}
}

// givenDeadline is a connection that keeps the read deadline as the session has given it.
type givenDeadline struct {
	*peerConn
	given atomic.Pointer[time.Time]
}

func (c *givenDeadline) SetReadDeadline(d time.Time) error {
	c.given.Store(&d)
	return c.peerConn.SetReadDeadline(d)
}

// TestSessionDeadlineWritten: the read deadline that the session writes, for itself and for its connection,
// has a monotonic reading, without which a step of the system clock would move it: when the session
// opens, and after a PONG. Not in a synctest bubble, whose clock has no such reading.
func TestSessionDeadlineWritten(t *testing.T) {
	for _, pong := range []bool{false, true} {
		t.Run(map[bool]string{false: "open", true: "PONG"}[pong], func(t *testing.T) {
			rec := logtest.NewRecorder()
			conn := &givenDeadline{peerConn: newPeerConn()}
			s, err := New(conn, "sid1", "websocket", transport.ConnParameters{PingInterval: time.Hour, PingTimeout: time.Hour}, slog.New(rec))
			require.NoError(t, err)
			logged(s, rec)
			t.Cleanup(func() { _ = s.Close() })
			require.NoError(t, s.InitSession())
			errs := readUntilError(s)
			set := func(change func(time.Time) time.Time) {
				s.upgradeLocker.Lock()
				defer s.upgradeLocker.Unlock() // also when change fails the test
				s.deadline = change(s.deadline)
			}
			if pong {
				s.ping()
				set(func(time.Time) time.Time { return time.Time{} })
				conn.given.Store(&time.Time{})
				conn.send(t, packet.PONG)
				conn.send(t, packet.NOOP) // the reader has finished the PONG
			}

			const step = 3 * time.Hour // past the deadline
			given := wallstep.Before(t, *conn.given.Load(), step)
			require.InDelta(t, 2*time.Hour, time.Until(given), float64(time.Minute))
			set(func(d time.Time) time.Time { return wallstep.Before(t, d, step) })
			require.NoError(t, conn.Close())
			require.Error(t, waitErr(t, errs))
			require.Equal(t, "transport error", closeRecord(t, rec)["reason"])
		})
	}
}

// TestSessionDeadlineRace: the reader looks at the read deadline while the goroutine of the heartbeat moves
// it. Each deadline is an hour in the past, so it has passed whichever of the two comes first, also when
// the deadline moves after fail has read the clock. Then fail takes no lock but that of the deadline, and
// the race detector sees the two accesses in any order when that lock is missing.
func TestSessionDeadlineRace(t *testing.T) {
	s := openSession(t, newPeerConn(), time.Hour, time.Hour, logtest.NewRecorder())
	s.upgradeLocker.Lock()
	s.params.PingInterval, s.params.PingTimeout = -time.Hour, 0
	s.upgradeLocker.Unlock()
	require.NoError(t, s.setDeadline())
	moved := make(chan error, 1)
	go func() { moved <- s.setDeadline() }()
	require.Equal(t, io.EOF, s.fail(io.EOF))
	require.NoError(t, <-moved)
	require.Equal(t, "ping timeout", s.cause.Load().reason)
}
