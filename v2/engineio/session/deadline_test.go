package session

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal/logtest"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
)

// TestSessionHeartbeatSetsNoWriteDeadline: the heartbeat moves the read deadline of the
// connection, at the handshake, at each PING and after each PONG, and never its write
// deadline: writes are bounded by the transport's WriteTimeout, which a write deadline of
// the heartbeat would replace.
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

// TestSessionDeadlineClassification: once the heartbeat's read deadline has passed while
// no PING is outstanding, a failed read closes the session as "ping timeout" and a failed
// write as "transport error": a write is bounded by the transport, not by the heartbeat.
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
