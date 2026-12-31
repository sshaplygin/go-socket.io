package session

import (
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal/logtest"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
)

// pausablePeer is a peerConn that counts Pause and Resume, as the polling transport
// is paused for an upgrade.
type pausablePeer struct{ *peerConn }

func (c pausablePeer) Pause() {
	c.mu.Lock()
	c.paused++
	c.mu.Unlock()
}

func (c pausablePeer) Resume() {
	c.mu.Lock()
	c.resumed++
	c.mu.Unlock()
}

// probe sends the upgrade probe `2probe` on next and checks the answer `3probe`.
func probe(t *testing.T, next *peerConn) {
	t.Helper()
	select {
	case next.in <- scriptedPacket{ft: frame.String, pt: packet.PING, data: "probe"}:
	case <-time.After(5 * time.Second):
		t.Fatal("probe not read")
	}
	require.Equal(t, writtenPacket{ft: frame.String, pt: packet.PONG, data: "probe"}, next.receive(t))
}

// TestSessionUpgradeAnswersPollWithNoop: once the probe is answered, the session
// writes a NOOP (`6`) to the old transport, before the client sends UPGRADE. On
// polling it answers the pending poll, which a client waits for before it pauses
// polling and sends UPGRADE (Engine.IO v4 upgrade sequence).
func TestSessionUpgradeAnswersPollWithNoop(t *testing.T) {
	old := pausablePeer{newPeerConn()}
	s := newTestSession(t, old, "polling")
	next := newPeerConn()
	done := make(chan struct{})
	go func() { defer close(done); s.upgrading("websocket", next) }()

	probe(t, next)
	require.Equal(t, writtenPacket{ft: frame.String, pt: packet.NOOP}, old.receive(t),
		"the NOOP must come before UPGRADE")

	next.send(t, packet.UPGRADE)
	<-done
	require.Equal(t, "websocket", s.Transport())
}

// TestSessionUpgradePausesOnUpgradePacket: the old transport is paused when UPGRADE
// (`5`) arrives, as the Node server pauses only then, not when the probe is answered.
func TestSessionUpgradePausesOnUpgradePacket(t *testing.T) {
	old := pausablePeer{newPeerConn()}
	s := newTestSession(t, old, "polling")
	next := newPeerConn()
	done := make(chan struct{})
	go func() { defer close(done); s.upgrading("websocket", next) }()

	probe(t, next)
	require.Equal(t, packet.NOOP, old.receive(t).pt)
	old.mu.Lock()
	paused := old.paused
	old.mu.Unlock()
	require.Zero(t, paused, "the probe does not pause the old transport")

	next.send(t, packet.UPGRADE)
	<-done
	require.Equal(t, "websocket", s.Transport())
	require.Equal(t, 1, old.paused)
	require.Equal(t, 0, old.resumed)
}

// TestSessionCloseDuringUpgrade: a session that ends between the answer to the probe and UPGRADE
// ends at once, with its polling connection, but the candidate stays open for a client that is
// pausing polling: it sends UPGRADE next, and only after that it notices the close of the
// candidate. The candidate is closed when UPGRADE arrives, when the client leaves or at the end
// of the upgrade window. Before the answer to the probe it is closed with the session.
func TestSessionCloseDuringUpgrade(t *testing.T) {
	open := func(t *testing.T, c *peerConn) {
		t.Helper()
		select {
		case <-c.done:
			t.Fatal("the candidate is closed with the session")
		default:
		}
	}
	for name, tc := range map[string]struct {
		window time.Duration
		end    func(t *testing.T, next *peerConn)
	}{
		"UPGRADE": {time.Hour, func(t *testing.T, next *peerConn) {
			open(t, next)
			next.send(t, packet.UPGRADE)
		}},
		"another packet": {time.Hour, func(t *testing.T, next *peerConn) {
			open(t, next)
			next.send(t, packet.MESSAGE)
		}},
		"no packet": {100 * time.Millisecond, func(*testing.T, *peerConn) {}},
	} {
		t.Run(name, func(t *testing.T) {
			old, next := pausablePeer{newPeerConn()}, newPeerConn()
			s := newTestSession(t, old, "polling")
			require.True(t, s.reserveUpgrade(tc.window))
			done := make(chan struct{})
			go func() { defer close(done); s.upgrading("websocket", next) }()
			probe(t, next)
			require.Equal(t, packet.NOOP, old.receive(t).pt) // the upgrade waits for UPGRADE from now on
			require.NoError(t, s.Close())
			require.NoError(t, s.Close(), "a second close changes nothing")
			old.waitClosed(t)
			<-done // the session does not wait for the client
			tc.end(t, next)
			next.waitClosed(t)
			require.Equal(t, "polling", s.Transport())
			require.False(t, s.reserveUpgrade(time.Hour))
		})
	}
	t.Run("before the probe", func(t *testing.T) {
		next := newPeerConn()
		s := newTestSession(t, pausablePeer{newPeerConn()}, "polling")
		s.Upgrade("websocket", next)
		require.NoError(t, s.Close())
		next.waitClosed(t)
	})
}

// TestSessionPingTimeoutDuringUpgrade: a ping timeout between the probe and UPGRADE
// closes the session once, and the session is not switched to the websocket candidate that
// waits for UPGRADE. The upgrade starts before the heartbeat here, so the probe is answered
// before the timeout can fire.
func TestSessionPingTimeoutDuringUpgrade(t *testing.T) {
	rec := logtest.NewRecorder()
	old := pausablePeer{newPeerConn()}
	s, err := New(old, "sid1", "polling", transport.ConnParameters{
		PingInterval: 5 * time.Millisecond, PingTimeout: 10 * time.Millisecond,
	}, slog.New(rec))
	require.NoError(t, err)
	logged(s, rec)
	t.Cleanup(func() { _ = s.Close() })
	next := newPeerConn()
	done := make(chan struct{})
	go func() { defer close(done); s.upgrading("websocket", next) }()
	probe(t, next)

	go func() { _ = s.InitSession() }() // starts the heartbeat; nobody answers its PING
	old.waitClosed(t)
	<-done
	next.send(t, packet.UPGRADE)
	next.waitClosed(t)
	require.Equal(t, "polling", s.Transport())
	require.Equal(t, "ping timeout", closeRecord(t, rec)["reason"])
}

// TestSessionUpgradeDefaultWindow: an upgrade started without the reservation of
// engineio.Server, so without a timeout, gets the 10 s default window instead of an
// expired one: its probe is answered and UPGRADE switches the session.
func TestSessionUpgradeDefaultWindow(t *testing.T) {
	s := newTestSession(t, pausablePeer{newPeerConn()}, "polling")
	next := newPeerConn()
	s.Upgrade("websocket", next)
	probe(t, next)
	next.send(t, packet.UPGRADE)
	require.Eventually(t, func() bool { return s.Transport() == "websocket" }, 5*time.Second, time.Millisecond)
}

// gonePeer is a connection whose peer has ended it, as the websocket connection is once a
// reader has found that out and closed it.
type gonePeer struct{ *peerConn }

func (c gonePeer) PeerClosed() bool { return true }

// closedPeer is a gonePeer that also refuses a deadline, as a closed connection does.
type closedPeer struct{ gonePeer }

func (c closedPeer) SetReadDeadline(time.Time) error { return errors.New("closed") }

// TestSessionPeerGoneAfterSwitch: when the peer is gone right after an upgrade has switched
// the session, the read deadline cannot be set on the connection that a reader has closed. The
// session then ends with "transport close", as with the failure of that reader.
func TestSessionPeerGoneAfterSwitch(t *testing.T) {
	s := newTestSession(t, pausablePeer{newPeerConn()}, "polling")
	next := newPeerConn()
	done := make(chan struct{})
	go func() { defer close(done); s.upgrading("websocket", closedPeer{gonePeer{next}}) }()
	probe(t, next)
	next.send(t, packet.UPGRADE)
	<-done
	require.Equal(t, "transport close", s.CloseReason())
}

// TestSessionWritePeerGone: a write that fails because the reader has found that the peer has
// ended the connection, and closed it, ends the session with "transport close", although no
// read has failed yet, and so does that of OPEN. On another connection a failed write is a
// "transport error".
func TestSessionWritePeerGone(t *testing.T) {
	peer, gone := newPeerConn(), newPeerConn()
	peer.failWrites.Store(true)
	gone.failWrites.Store(true)
	for want, conn := range map[string]transport.Conn{"transport error": peer, "transport close": gonePeer{gone}} {
		s := newTestSession(t, conn, "websocket")
		w, err := s.NextWriter(frame.String)
		require.NoError(t, err)
		require.ErrorIs(t, w.Close(), errWriteFailed)
		require.Equal(t, want, s.CloseReason())

		s = newTestSession(t, conn, "websocket")
		require.ErrorIs(t, s.InitSession(), errWriteFailed)
		require.Equal(t, want, s.CloseReason(), "after a failed OPEN")
	}
}
