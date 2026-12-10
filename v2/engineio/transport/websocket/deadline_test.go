package websocket

import (
	"bufio"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/gobwas/ws"
	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
)

// writeDeadlines is a connection that records the non-zero write deadlines set on it.
type writeDeadlines struct {
	net.Conn
	set []time.Time
}

func (c *writeDeadlines) SetWriteDeadline(t time.Time) error {
	if !t.IsZero() {
		c.set = append(c.set, t)
	}
	return c.Conn.SetWriteDeadline(t)
}

// pipeHijacker is a ResponseWriter whose Hijack returns one end of a net.Pipe that the
// test does not read, so writing the 101 response blocks.
type pipeHijacker struct {
	*httptest.ResponseRecorder
	conn net.Conn
}

func (h pipeHijacker) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return h.conn, bufio.NewReadWriter(bufio.NewReader(h.conn), bufio.NewWriter(h.conn)), nil
}

// TestAcceptWriteTimeout: WriteTimeout bounds the write of the 101 response; a negative
// value leaves it unbounded and arms no write deadline; zero arms the 10 s default.
func TestAcceptWriteTimeout(t *testing.T) {
	const timeout = 100 * time.Millisecond
	accept := func(d time.Duration) (<-chan error, net.Conn, *writeDeadlines) {
		pipe, peer := net.Pipe()
		server := &writeDeadlines{Conn: pipe}
		t.Cleanup(func() { _ = server.Close(); _ = peer.Close() })
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Header.Set("Upgrade", "websocket")
		r.Header.Set("Connection", "Upgrade")
		r.Header.Set("Sec-WebSocket-Version", "13")
		r.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
		errs := make(chan error, 1)
		go func() {
			_, err := (&Transport{WriteTimeout: d}).Accept(pipeHijacker{httptest.NewRecorder(), server}, r)
			errs <- err
		}()
		return errs, peer, server
	}

	start := time.Now()
	errs, _, _ := accept(timeout)
	select {
	case err := <-errs:
		require.ErrorIs(t, err, os.ErrDeadlineExceeded)
		require.Less(t, time.Since(start), timeout+2*time.Second)
	case <-time.After(5 * time.Second):
		t.Fatal("the 101 write is not bounded")
	}

	errs, peer, server := accept(-1)
	select {
	case err := <-errs:
		t.Fatalf("Accept returned %v with WriteTimeout disabled", err)
	case <-time.After(3 * timeout):
	}
	_ = peer.Close()
	require.Error(t, <-errs)
	require.Empty(t, server.set, "a negative WriteTimeout armed a write deadline")

	start = time.Now()
	errs, peer, server = accept(0)
	go func() { _, _ = io.Copy(io.Discard, peer) }()
	require.NoError(t, <-errs)
	requireArmed(t, server.set, start, 10*time.Second) // the default bounds the 101
}

// writeUntilError writes messages of 512 KiB to c until one fails, at most 64 MiB, and
// returns that error and how long the failed write took. It fails the test when no
// write has failed within 5 s, as an unbounded write would block.
func writeUntilError(t *testing.T, c transport.Conn) (time.Duration, error) {
	t.Helper()
	type result struct {
		took time.Duration
		err  error
	}
	done := make(chan result, 1)
	go func() {
		data := make([]byte, 512<<10)
		for i := 0; i < 128; i++ {
			start := time.Now()
			w, err := c.NextWriter(frame.Binary, packet.MESSAGE)
			if err == nil {
				if _, err = w.Write(data); err == nil {
					err = w.Close()
				}
			}
			if err != nil {
				done <- result{time.Since(start), err}
				return
			}
		}
		done <- result{0, errors.New("no write failed")}
	}()
	select {
	case r := <-done:
		return r.took, r.err
	case <-time.After(5 * time.Second):
		t.Fatal("a message write is not bounded") // the cleanup closes c
		return 0, nil
	}
}

// TestMessageWriteTimeout: a peer that stops reading fails a message write within
// WriteTimeout, on the client side as on the server side.
func TestMessageWriteTimeout(t *testing.T) {
	const timeout = 200 * time.Millisecond
	for _, side := range []string{"client", "server"} {
		t.Run(side, func(t *testing.T) {
			c, peer := connPair(t, &Transport{WriteTimeout: timeout}) // the peer never reads
			if side == "server" {
				c = peer
			}
			took, err := writeUntilError(t, c)
			require.ErrorIs(t, err, os.ErrDeadlineExceeded)
			require.GreaterOrEqual(t, took, timeout)
			require.Less(t, took, timeout+2*time.Second)
		})
	}
}

// TestMessageWriteDeadlines: the deadline armed for a message, and the one armed for a
// control frame answer, is cleared after its write; and an earlier deadline set through
// SetWriteDeadline applies to message writes. A deadline that stayed armed would be in
// the past after an idle period of three times WriteTimeout, and the socket carries the
// earliest deadline: the close frame owed to a peer that then sends a frame over the
// limit would fail at once. The peer must read that frame with status 1009.
func TestMessageWriteDeadlines(t *testing.T) {
	const timeout = 50 * time.Millisecond
	for _, after := range []string{"message", "pong"} {
		t.Run("cleared after a "+after, func(t *testing.T) {
			client, server := connPair(t, &Transport{WriteTimeout: timeout})
			raw := server.(*conn).mc.raw // the peer's socket, driven frame by frame
			require.NoError(t, raw.SetReadDeadline(time.Now().Add(5*time.Second)))
			peerFrame := func() (ws.OpCode, []byte) {
				h, err := ws.ReadHeader(raw)
				require.NoError(t, err)
				body := make([]byte, h.Length)
				_, err = io.ReadFull(raw, body)
				require.NoError(t, err)
				ws.Cipher(body, h.Mask, 0) // a client masks its frames
				return h.OpCode, body
			}
			read := make(chan error, 1)
			go func() { // answers the ping and fails on the frame over the limit
				for {
					if _, _, _, err := client.NextReader(); err != nil {
						read <- err
						return
					}
				}
			}()

			if after == "message" {
				sendPacket(t, client, frame.String, packet.MESSAGE, []byte("x"))
				readPacket(t, server)
			} else {
				require.NoError(t, ws.WriteFrame(raw, ws.NewPingFrame([]byte("p"))))
				op, _ := peerFrame()
				require.Equal(t, ws.OpPong, op)
			}
			time.Sleep(3 * timeout)
			require.NoError(t, ws.WriteHeader(raw, ws.Header{Fin: true, OpCode: ws.OpText, Length: 1 << 30}))

			select {
			case err := <-read:
				require.ErrorIs(t, err, ErrTooLarge)
			case <-time.After(5 * time.Second):
				t.Fatal("the frame over the limit did not fail the read")
			}
			op, body := peerFrame()
			require.Equal(t, ws.OpClose, op)
			code, _ := ws.ParseCloseFrameData(body)
			require.Equal(t, ws.StatusMessageTooBig, code, "the close frame was written under a stale deadline")
		})
	}
	t.Run("earlier deadline", func(t *testing.T) {
		client, _ := connPair(t, &Transport{})
		start := time.Now()
		require.NoError(t, client.SetWriteDeadline(start.Add(timeout)))
		_, err := writeUntilError(t, client)
		require.ErrorIs(t, err, os.ErrDeadlineExceeded)
		require.Less(t, time.Since(start), 2*time.Second)
	})
}

// TestStalledMessageHitsReadDeadline: a message whose frame stops arriving midway fails
// the read at the read deadline, as a polling POST body does.
func TestStalledMessageHitsReadDeadline(t *testing.T) {
	client, server := connPair(t, &Transport{})
	require.NoError(t, server.SetReadDeadline(time.Now().Add(100*time.Millisecond)))
	raw := client.(*conn).mc.raw
	h := ws.Header{Fin: true, OpCode: ws.OpBinary, Length: 10, Masked: true, Mask: ws.NewMask()}
	require.NoError(t, ws.WriteHeader(raw, h))
	_, err := raw.Write([]byte("4ab"))
	require.NoError(t, err)
	start := time.Now()
	_, _, _, err = server.NextReader()
	require.ErrorIs(t, err, os.ErrDeadlineExceeded)
	require.Less(t, time.Since(start), 2*time.Second)
}

// firstWrite is a connection that closes started when its first Write begins.
type firstWrite struct {
	net.Conn
	once    sync.Once
	started chan struct{}
}

func (c *firstWrite) Write(p []byte) (int, error) {
	c.once.Do(func() { close(c.started) })
	return c.Conn.Write(p)
}

// TestControlWriteTimeout: WriteTimeout bounds the pong the reader writes for a peer's
// ping, as it bounds a message. The peer sends a ping and never reads (net.Pipe, so the
// pong blocks at once); a message writer queued behind the pong returns too, and the
// read fails with the deadline. Before the bound, both stayed blocked until Close.
func TestControlWriteTimeout(t *testing.T) {
	const timeout, margin = 100 * time.Millisecond, 2 * time.Second
	pipe, peer := net.Pipe()
	raw := &firstWrite{Conn: pipe, started: make(chan struct{})}
	t.Cleanup(func() { _ = pipe.Close(); _ = peer.Close() })
	mc, err := newMessageConn(raw, nil, false, 1<<10, 0)
	require.NoError(t, err)
	mc.writeTimeout = timeout

	read := make(chan error, 1)
	go func() { _, _, err := mc.readMessage(); read <- err }()
	require.NoError(t, ws.WriteFrame(peer, ws.MaskFrameInPlace(ws.NewPingFrame([]byte("p")))))
	<-raw.started // the pong is being written under the write lock
	write := make(chan error, 1)
	go func() { write <- mc.writeMessage(ws.OpText, []byte("4x")) }()

	bound := time.After(timeout + margin)
	select {
	case err := <-read:
		require.ErrorIs(t, err, os.ErrDeadlineExceeded)
	case <-bound:
		t.Fatal("the pong write is not bounded")
	}
	select {
	case err := <-write:
		require.Error(t, err)
	case <-bound:
		t.Fatal("the writer queued behind the pong is still blocked")
	}
}

// TestCloseFrameKeepsDeadline: a close frame sent while a writer is stalled is still
// bounded by closeTimeout. The peer never reads (net.Pipe) and sends a frame over the
// limit; the stalled writer fails at closeTimeout and clears the deadline it armed, and
// the close frame that waited for its lock must not then block forever: the read
// returns ErrTooLarge within twice closeTimeout plus a 2 s margin. A deadline a minute
// away that arrives after closeWith has recorded its own, from a writer that arms or
// from SetWriteDeadline, does not replace the close deadline either.
func TestCloseFrameKeepsDeadline(t *testing.T) {
	for _, late := range []string{"none", "writer", "SetWriteDeadline"} {
		t.Run("later deadline: "+late, func(t *testing.T) {
			pipe, peer := net.Pipe()
			raw := &firstWrite{Conn: pipe, started: make(chan struct{})}
			t.Cleanup(func() { _ = pipe.Close(); _ = peer.Close() })
			mc, err := newMessageConn(raw, nil, false, 1<<10, 0)
			require.NoError(t, err)
			mc.writeTimeout = time.Minute

			go func() { _ = mc.writeMessage(ws.OpText, []byte("4x")) }()
			<-raw.started // the writer holds the write lock and its write is stalled
			read := make(chan error, 1)
			go func() { _, _, err := mc.readMessage(); read <- err }()
			h := ws.Header{Fin: true, OpCode: ws.OpText, Length: 1<<10 + 1, Masked: true, Mask: ws.NewMask()}
			go func() { _ = ws.WriteHeader(peer, h) }()

			if late != "none" {
				require.Eventually(t, func() bool { // closeWith has recorded its deadline
					mc.deadlineMu.Lock()
					defer mc.deadlineMu.Unlock()
					return !mc.closeBy.IsZero()
				}, 5*time.Second, time.Millisecond)
				later := time.Now().Add(time.Minute)
				if late == "writer" {
					mc.arm(later)
				} else {
					require.NoError(t, mc.setWriteDeadline(later))
				}
			}
			select {
			case err := <-read:
				require.ErrorIs(t, err, ErrTooLarge)
			case <-time.After(2*closeTimeout + 2*time.Second):
				t.Fatal("the close frame write is not bounded")
			}
		})
	}
}

// requireArmed checks the write deadlines recorded since start: none when want is zero,
// otherwise one, want after the write began.
func requireArmed(t *testing.T, set []time.Time, start time.Time, want time.Duration) {
	t.Helper()
	if want == 0 {
		require.Empty(t, set, "write deadlines armed")
		return
	}
	require.Len(t, set, 1)
	require.WithinRange(t, set[0], start.Add(want), time.Now().Add(want))
}

// TestMessageWriteTimeoutResolution: the write deadline armed for a message, on the
// server and on the client side, is 10 s from the write for a zero WriteTimeout; a
// negative WriteTimeout arms none, so the write is not bounded by the default either.
func TestMessageWriteTimeoutResolution(t *testing.T) {
	for _, tc := range []struct{ timeout, want time.Duration }{{-1, 0}, {0, 10 * time.Second}} {
		client, server := connPair(t, &Transport{WriteTimeout: tc.timeout})
		for _, c := range []transport.Conn{client, server} {
			mc := c.(*conn).mc
			rec := &writeDeadlines{Conn: mc.raw}
			mc.raw = rec
			start := time.Now()
			sendPacket(t, c, frame.String, packet.MESSAGE, []byte("x"))
			requireArmed(t, rec.set, start, tc.want)
		}
	}
}
