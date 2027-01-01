package engineio_test

import (
	"bytes"
	"context"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/gobwas/ws"
	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/session"
)

// wsPeer is a websocket client that the test drives frame by frame.
type wsPeer struct {
	*net.TCPConn
	r io.Reader // the connection behind what the handshake has read past the response
}

// send writes one masked frame.
func (p wsPeer) send(t *testing.T, f ws.Frame) {
	t.Helper()
	require.NoError(t, ws.WriteFrame(p, ws.MaskFrameInPlace(f)))
}

// reset closes the connection with a RST.
func (p wsPeer) reset(t *testing.T) {
	t.Helper()
	require.NoError(t, p.SetLinger(0))
	require.NoError(t, p.Close())
}

// openPeer opens a session on websocket or, with upgraded, on polling and upgrades it.
func (f *guardFixture) openPeer(t *testing.T, upgraded bool) (wsPeer, engineio.Conn) {
	t.Helper()
	target, conn := "ws"+strings.TrimPrefix(f.url, "http")+"/?EIO=4&transport=websocket", engineio.Conn(nil)
	if upgraded {
		conn = f.openPolling(t)
		target += "&sid=" + conn.ID()
	}
	raw, br, _, err := ws.Dial(context.Background(), target)
	require.NoError(t, err)
	t.Cleanup(func() { _ = raw.Close() })
	p := wsPeer{raw.(*net.TCPConn), raw}
	if br != nil {
		p.r = br
	}
	if !upgraded {
		return p, f.accept(t)
	}
	p.send(t, ws.NewTextFrame([]byte("2probe")))
	h, err := ws.ReadHeader(p.r)
	require.NoError(t, err)
	_, err = io.CopyN(io.Discard, p.r, h.Length) // 3probe
	require.NoError(t, err)
	p.send(t, ws.NewTextFrame([]byte("5")))
	require.Eventually(t, func() bool { return conn.(*session.Session).Transport() == "websocket" },
		5*time.Second, time.Millisecond)
	return p, conn
}

// writeUntilError writes messages to conn until one fails.
func writeUntilError(conn engineio.Conn, size int) error {
	data := bytes.Repeat([]byte("a"), size)
	for {
		w, err := conn.NextWriter(frame.String)
		if err != nil {
			return err
		}
		_, _ = w.Write(data)
		if err = w.Close(); err != nil {
			return err
		}
	}
}

// TestPeerClose: the reason of a session whose websocket connection ends, on a session
// opened on websocket and after an upgrade. A close frame of the peer and a connection that
// is lost while the server reads give "transport close"; a violation by the peer and a failed
// or expired write give "transport error"; a peer that does not answer PING gives "ping
// timeout". docs/V2_PROTOCOL.md has the rule and the reasons of the Node server.
func TestPeerClose(t *testing.T) {
	const closed, failed = "transport close", "transport error"
	const unread = ", nobody reads" // the suffix of a case whose write meets the end first
	normal := ws.NewCloseFrameBody(ws.StatusNormalClosure, "")
	// send returns a peer that writes frames and keeps the connection open.
	send := func(frames ...ws.Frame) func(*testing.T, wsPeer, engineio.Conn) {
		return func(t *testing.T, p wsPeer, _ engineio.Conn) {
			for _, f := range frames {
				p.send(t, ws.NewFrame(f.Header.OpCode, f.Header.Fin, bytes.Clone(f.Payload))) // send masks in place
			}
		}
	}
	// cut returns a peer that ends the connection after the header of a frame.
	cut := func(op ws.OpCode, first ...ws.Frame) func(*testing.T, wsPeer, engineio.Conn) {
		return func(t *testing.T, p wsPeer, conn engineio.Conn) {
			send(first...)(t, p, conn)
			require.NoError(t, ws.WriteHeader(p, ws.Header{Fin: true, OpCode: op, Length: 2, Masked: true}))
			require.NoError(t, p.CloseWrite())
		}
	}
	fragment := ws.NewFrame(ws.OpText, false, []byte("4ab"))
	for _, tc := range []struct {
		name, reason string
		opts         engineio.Options
		end          func(t *testing.T, p wsPeer, conn engineio.Conn)
	}{
		{"close frame", closed, engineio.Options{}, send(ws.NewCloseFrame(normal))},
		{"close frame without a status", closed, engineio.Options{}, send(ws.NewCloseFrame(nil))},
		{"close frame with an application status", closed, engineio.Options{}, send(ws.NewCloseFrame(ws.NewCloseFrameBody(4000, "bye")))},
		{"close frame with a status registered after RFC 6455", closed, engineio.Options{}, send(ws.NewCloseFrame(ws.NewCloseFrameBody(1012, "")))},
		{"close frame between fragments", closed, engineio.Options{}, send(fragment, ws.NewCloseFrame(normal))},
		{"close frame, then a reset", closed, engineio.Options{}, func(t *testing.T, p wsPeer, _ engineio.Conn) {
			p.send(t, ws.NewCloseFrame(bytes.Clone(normal)))
			p.reset(t)
		}},
		{"close frame while the server writes", closed, engineio.Options{}, func(t *testing.T, p wsPeer, conn engineio.Conn) {
			for range 4 {
				go func() { _ = writeUntilError(conn, 100) }()
			}
			_, err := io.CopyN(io.Discard, p.r, 10_000) // the writers run
			require.NoError(t, err)
			p.send(t, ws.NewCloseFrame(bytes.Clone(normal)))
			_, _ = io.Copy(io.Discard, p.r)
		}},
		{"websocket ping, then a close frame", closed, engineio.Options{}, func(t *testing.T, p wsPeer, _ engineio.Conn) {
			p.send(t, ws.NewPingFrame([]byte("a")))
			for op := ws.OpText; op != ws.OpPong; { // OPEN comes first on websocket
				h, err := ws.ReadHeader(p.r)
				require.NoError(t, err)
				_, err = io.CopyN(io.Discard, p.r, h.Length)
				require.NoError(t, err)
				op = h.OpCode
			}
			p.send(t, ws.NewCloseFrame(bytes.Clone(normal)))
		}},
		{"FIN", closed, engineio.Options{}, func(t *testing.T, p wsPeer, _ engineio.Conn) { require.NoError(t, p.CloseWrite()) }},
		{"FIN while the server writes and the peer reads", closed, engineio.Options{}, func(t *testing.T, p wsPeer, conn engineio.Conn) {
			for range 4 {
				go func() { _ = writeUntilError(conn, 100) }()
			}
			_, err := io.CopyN(io.Discard, p.r, 10_000) // the writers run
			require.NoError(t, err)
			require.NoError(t, p.CloseWrite())
			_, _ = io.Copy(io.Discard, p.r)
		}},
		{"FIN inside a frame", closed, engineio.Options{}, cut(ws.OpText)},
		{"FIN inside a close frame", closed, engineio.Options{}, cut(ws.OpClose)},
		{"FIN inside a close frame between fragments", closed, engineio.Options{}, cut(ws.OpClose, fragment)},
		{"reset", closed, engineio.Options{}, func(t *testing.T, p wsPeer, _ engineio.Conn) { p.reset(t) }},

		{"frame without a mask", failed, engineio.Options{}, func(t *testing.T, p wsPeer, _ engineio.Conn) {
			require.NoError(t, ws.WriteFrame(p, ws.NewTextFrame([]byte("4a"))))
		}},
		{"reserved opcode", failed, engineio.Options{}, send(ws.NewFrame(3, true, []byte("4a")))},
		{"invalid UTF-8", failed, engineio.Options{}, send(ws.NewTextFrame([]byte{'4', 0xff}))},
		{"close frame with an invalid status", failed, engineio.Options{}, send(ws.NewCloseFrame(ws.NewCloseFrameBody(1005, "")))},
		{"close frame with a status above 4999", failed, engineio.Options{}, send(ws.NewCloseFrame(ws.NewCloseFrameBody(5000, "")))},
		{"message above MaxPayload", failed, engineio.Options{MaxPayload: 200}, send(ws.NewTextFrame(bytes.Repeat([]byte("4"), 201)))},
		{"unknown packet type", failed, engineio.Options{}, send(ws.NewTextFrame([]byte("x")))},
		{"Engine.IO PING of the client", failed, engineio.Options{}, send(ws.NewTextFrame([]byte("2")))},
		{"no PONG", "ping timeout", engineio.Options{PingInterval: 100 * time.Millisecond, PingTimeout: 100 * time.Millisecond}, send()},

		// These return once a write has failed; the test reads only then (see below).
		{"write on a lost connection" + unread, failed, engineio.Options{}, func(t *testing.T, p wsPeer, conn engineio.Conn) {
			p.reset(t)
			require.Error(t, writeUntilError(conn, 100))
		}},
		{"expired WriteTimeout" + unread, failed, engineio.Options{WriteTimeout: 100 * time.Millisecond}, func(t *testing.T, _ wsPeer, conn engineio.Conn) {
			require.Error(t, writeUntilError(conn, 512<<10)) // the peer reads nothing
		}},
	} {
		for _, upgraded := range []bool{false, true} {
			name := map[bool]string{false: "websocket/", true: "upgraded/"}[upgraded] + tc.name
			t.Run(name, func(t *testing.T) {
				opts := tc.opts
				f := newGuardFixture(t, &opts)
				p, conn := f.openPeer(t, upgraded)
				read := make(chan error, 1)
				if strings.HasSuffix(tc.name, unread) {
					tc.end(t, p, conn)
					read <- readAll(conn)
				} else {
					go func() { read <- readAll(conn) }()
					tc.end(t, p, conn)
				}
				select {
				case err := <-read:
					require.Error(t, err)
				case <-time.After(10 * time.Second):
					t.Fatal("the session is still open")
				}
				require.Equal(t, tc.reason, conn.(engineio.Lifecycle).CloseReason())
				closes := f.rec.Wait(t, "engineio: session close")
				require.Len(t, closes, 1)
				require.Equal(t, tc.reason, closes[0]["reason"])
				require.Equal(t, "websocket", closes[0]["transport"])
				_, hasErr := closes[0]["err"]
				require.Equal(t, tc.reason == failed, hasErr, "err %q", closes[0]["err"])
			})
		}
	}
}
