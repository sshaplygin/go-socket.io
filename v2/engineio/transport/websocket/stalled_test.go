package websocket

import (
	"bytes"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/gobwas/ws"
)

// stalledConn is a TCP connection whose peer takes room more bytes. A Write that needs more sends
// what fits and returns at its deadline, or when the connection is closed, as with a full send
// buffer, but at a known byte and on every system.
type stalledConn struct {
	*closeRecorder
	blocked chan struct{} // capacity 1; a Write waits

	mu       sync.Mutex
	room     int
	deadline time.Time
	moved    chan struct{} // closed when the deadline changes
}

func newStalledConn(c *net.TCPConn, room int) *stalledConn {
	return &stalledConn{
		closeRecorder: &closeRecorder{TCPConn: c, closed: make(chan struct{})},
		blocked:       make(chan struct{}, 1), room: room, moved: make(chan struct{}),
	}
}

func (c *stalledConn) setRoom(n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.room = n
}

func (c *stalledConn) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.deadline = t
	close(c.moved)
	c.moved = make(chan struct{})
	return nil
}

func (c *stalledConn) SetDeadline(t time.Time) error {
	_ = c.SetWriteDeadline(t)
	return c.SetReadDeadline(t)
}

func (c *stalledConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	n := min(len(p), c.room)
	c.room -= n
	c.mu.Unlock()
	if n > 0 {
		if n, err := c.TCPConn.Write(p[:n]); err != nil {
			return n, err
		}
	}
	if n == len(p) {
		return n, nil
	}
	select {
	case c.blocked <- struct{}{}:
	default:
	}
	for {
		c.mu.Lock()
		deadline, moved := c.deadline, c.moved
		c.mu.Unlock()
		var passed <-chan time.Time
		if !deadline.IsZero() {
			passed = time.After(time.Until(deadline))
		}
		select {
		case <-moved:
		case <-passed:
			return n, os.ErrDeadlineExceeded
		case <-c.closed:
			return n, net.ErrClosed
		}
	}
}

// within fails the test unless ch is closed or has a value in time.
func within[T any](t *testing.T, ch <-chan T, d time.Duration, what string) (v T) {
	t.Helper()
	select {
	case v = <-ch:
	case <-time.After(d):
		t.Fatalf("%s: not within %v", what, d)
	}
	return v
}

// TestCloseCutsTheWrite: Close ends a write that waits for the peer, and the peer gets the part of
// the message that was sent, then the end of the connection: a close frame would be data of the
// message.
func TestCloseCutsTheWrite(t *testing.T) {
	const sent = 1000
	s, p := tcpPair(t)
	conn := newStalledConn(s, sent)
	c, err := newMessageConn(conn, nil, false, 1<<20, 0)
	if err != nil {
		t.Fatal(err)
	}
	written := make(chan error, 1)
	go func() { written <- c.writeMessage(ws.OpBinary, make([]byte, 10*sent)) }()
	within(t, conn.blocked, 10*time.Second, "the write")
	conn.setRoom(math.MaxInt) // for a frame after the write
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := within(t, written, 10*time.Second, "the end of the write"); !errors.Is(err, net.ErrClosed) {
		t.Errorf("writeMessage = %v; want net.ErrClosed", err)
	}
	if err := p.SetDeadline(time.Now().Add(20 * time.Second)); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(p)
	if err != nil {
		t.Fatalf("the peer read %v; want EOF", err)
	}
	head := []byte{0x82, 126, 10 * sent >> 8, 10 * sent & 0xff}
	if want := append(head, make([]byte, sent-len(head))...); !bytes.Equal(got, want) {
		t.Errorf("the peer got %d bytes, of which the last ones are %x; want the first %d of the message", len(got), got[max(0, len(got)-4):], sent)
	}
	_ = p.Close()
	within(t, conn.closed, 10*time.Second, "the close of the socket")
}

// TestCloseWithFullBuffer: when the peer takes no byte, the close frame has a bound, and so have the
// close_notify and the FIN over TLS, where a write can also be in progress. crypto/tls alone would
// wait for its close_notify for 5 s.
func TestCloseWithFullBuffer(t *testing.T) {
	socketClosed := func(t *testing.T, c *messageConn, conn *stalledConn) {
		t.Helper()
		start := time.Now()
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		within(t, conn.closed, 20*time.Second, "the close of the socket")
		if d := time.Since(start); d > 2*closeTimeout+2*time.Second {
			t.Errorf("socket closed %v after Close; want at most %v", d, 2*closeTimeout)
		}
	}
	t.Run("TCP", func(t *testing.T) {
		s, _ := tcpPair(t)
		conn := newStalledConn(s, 0)
		c, err := newMessageConn(conn, nil, false, 1<<20, 0)
		if err != nil {
			t.Fatal(err)
		}
		socketClosed(t, c, conn)
	})
	for _, writes := range []bool{false, true} {
		name := "TLS"
		if writes {
			name = "TLS, a write in progress"
		}
		t.Run(name, func(t *testing.T) {
			s, p := tcpPair(t)
			conn := newStalledConn(s, math.MaxInt)
			raw := tlsServer(t, conn, p)
			c, err := newMessageConn(raw, nil, false, 1<<20, 0)
			if err != nil {
				t.Fatal(err)
			}
			conn.setRoom(0)
			if writes {
				go func() { _ = c.writeMessage(ws.OpBinary, make([]byte, 1000)) }()
				within(t, conn.blocked, 10*time.Second, "the write")
			}
			socketClosed(t, c, conn)
		})
	}
	t.Run("TLS, a violation of the peer", func(t *testing.T) {
		s, p := tcpPair(t)
		conn := newStalledConn(s, math.MaxInt)
		raw := tlsServer(t, conn, p)
		c, err := newMessageConn(raw, nil, false, 1<<20, 0)
		if err != nil {
			t.Fatal(err)
		}
		conn.setRoom(0)
		start := time.Now()
		_ = c.fail(ErrTooLarge)
		within(t, conn.closed, 20*time.Second, "the close of the socket")
		if d := time.Since(start); d > 2*closeTimeout+2*time.Second {
			t.Errorf("socket closed after %v; want at most %v", d, 2*closeTimeout)
		}
	})
}

// TestCloseOverTLS: the peer of a TLS connection reads the close frame and then EOF. The socket stays
// open to drain what the peer still sends, until the peer has closed its end or closeTimeout has passed.
func TestCloseOverTLS(t *testing.T) {
	for _, peerCloses := range []bool{true, false} {
		t.Run(fmt.Sprintf("the peer closes: %v", peerCloses), func(t *testing.T) {
			s, p := tcpPair(t)
			conn := newStalledConn(s, math.MaxInt)
			peer := tls.Client(p, &tls.Config{InsecureSkipVerify: true})
			raw := tlsServerFor(t, conn, peer)
			c, err := newMessageConn(raw, nil, false, 1<<20, 0)
			if err != nil {
				t.Fatal(err)
			}
			if err := peer.SetDeadline(time.Now().Add(20 * time.Second)); err != nil {
				t.Fatal(err)
			}
			start := time.Now()
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}
			if f, err := readFrame(peer); err != nil || f.Header.OpCode != ws.OpClose {
				t.Fatalf("frame %+v, %v; want a close frame", f, err)
			}
			if _, err := readFrame(peer); !errors.Is(err, io.EOF) {
				t.Errorf("after the close frame: %v; want EOF", err)
			}
			if peerCloses {
				_ = p.Close()
			}
			within(t, conn.closed, 20*time.Second, "the close of the socket")
			if d := time.Since(start); !peerCloses && d < closeTimeout/2 {
				t.Errorf("socket closed after %v, while the peer could still send; want about %v", d, closeTimeout)
			}
		})
	}
}

// tlsServer returns the server end of a TLS connection between conn and p.
func tlsServer(t *testing.T, conn net.Conn, p net.Conn) *tls.Conn {
	t.Helper()
	return tlsServerFor(t, conn, tls.Client(p, &tls.Config{InsecureSkipVerify: true}))
}

func tlsServerFor(t *testing.T, conn net.Conn, peer *tls.Conn) *tls.Conn {
	t.Helper()
	ts := httptest.NewTLSServer(nil)
	defer ts.Close()
	server := tls.Server(conn, &tls.Config{Certificates: ts.TLS.Certificates})
	done := make(chan error, 1)
	go func() { done <- peer.Handshake() }()
	if err := server.Handshake(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	return server
}
