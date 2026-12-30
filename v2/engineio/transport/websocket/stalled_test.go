package websocket

import (
	"bytes"
	"errors"
	"io"
	"math"
	"net"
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

// TestCloseWithFullBuffer: when the peer takes no byte, the close frame has a bound.
func TestCloseWithFullBuffer(t *testing.T) {
	s, _ := tcpPair(t)
	conn := newStalledConn(s, 0)
	c, err := newMessageConn(conn, nil, false, 1<<20, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	within(t, conn.closed, 20*time.Second, "the close of the socket")
}
