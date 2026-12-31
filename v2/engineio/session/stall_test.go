package session

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gobwas/ws"
	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal/logtest"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// pipeEnd is the server's end of a pipe. It holds the write deadline back until release, so
// that the test decides when the deadline can pass, however slow the machine is.
type pipeEnd struct {
	net.Conn
	mu       sync.Mutex
	released bool
	deadline time.Time // the last one set, for release
}

func (c *pipeEnd) SetWriteDeadline(t time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.deadline = t
	if !c.released {
		return nil
	}
	return c.Conn.SetWriteDeadline(t)
}

func (c *pipeEnd) SetDeadline(t time.Time) error {
	_ = c.SetWriteDeadline(t)
	return c.SetReadDeadline(t)
}

// release applies the deadline of the write in progress, also when it has passed.
func (c *pipeEnd) release() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.released = true
	return c.Conn.SetWriteDeadline(c.deadline)
}

// firstConn is a listener that accepts conn before the connections of Listener.
type firstConn struct {
	net.Listener
	conn chan net.Conn // capacity 1
}

func (l firstConn) Accept() (net.Conn, error) {
	select {
	case c := <-l.conn:
		return c, nil
	default:
		return l.Listener.Accept()
	}
}

// stalledConn returns a server connection of the named transport with WriteTimeout timeout,
// the pipe end below it and its peer, which has read nothing of a message; on polling the peer
// has sent one GET. A pipe buffers nothing, so a write of any size waits for the peer on
// every system. A failed websocket Dial or Accept fails the test, within hang each.
func stalledConn(t *testing.T, name string, timeout time.Duration) (transport.Conn, *pipeEnd, net.Conn) {
	t.Helper()
	var conn transport.Conn
	accepted := make(chan transport.Conn, 1)
	refused := make(chan error, 1)
	var handler http.Handler
	if name == "polling" {
		conn, _ = (&polling.Transport{WriteTimeout: timeout}).Accept(nil, httptest.NewRequest(http.MethodGet, "/", nil))
		handler = conn.(http.Handler)
	} else {
		handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			c, err := (&websocket.Transport{WriteTimeout: timeout}).Accept(w, r)
			if err != nil {
				refused <- err
				return
			}
			accepted <- c
		})
	}
	peer, end := net.Pipe()
	held := &pipeEnd{Conn: end}
	srv := httptest.NewUnstartedServer(handler)
	first := make(chan net.Conn, 1)
	first <- held
	srv.Listener = firstConn{srv.Listener, first}
	srv.Start()
	t.Cleanup(srv.Close)
	t.Cleanup(func() { _ = peer.Close() })
	if name == "polling" {
		require.NoError(t, peer.SetWriteDeadline(time.Now().Add(hang)))
		_, err := io.WriteString(peer, "GET /?transport=polling HTTP/1.1\r\nHost: x\r\n\r\n")
		require.NoError(t, err)
		return conn, held, peer
	}
	dialer := ws.Dialer{Timeout: hang, NetDial: func(context.Context, string, string) (net.Conn, error) { return peer, nil }}
	_, _, _, err := dialer.Dial(context.Background(), "ws://pipe")
	require.NoError(t, err)
	select {
	case conn = <-accepted:
	case err = <-refused:
	case <-time.After(hang):
		t.Fatal("the server did not accept the websocket connection")
	}
	require.NoError(t, err)
	return conn, held, peer
}

// hang bounds each wait for a step that no rule of the product bounds.
const hang = 10 * time.Second

// TestStalledPeerReleasesQueuedWriters: a peer that stops reading in the middle of a
// write ends the session within WriteTimeout plus a margin, with a PING queued behind the
// stalled write: the stalled writer fails with the deadline, the PING, a writer queued
// after it and the reader return, and the session closes as "transport error". The peer
// reads the first 64 bytes and stops, so the write is in flight (it holds the websocket
// write lock, or the batch of the only GET) before the PING is sent; Session.ping is
// called directly, with no timer to race. The deadline of the write can pass only when
// the PING and the writer wait (pipeEnd), so that both are behind the stalled write. The
// time counts from then: WriteTimeout runs since the start of the write, so no more than
// WriteTimeout is left. Without the PING, only the failed write can end the session: on
// polling the queued writer waits for a poll that never comes until the failure closes
// the payload.
func TestStalledPeerReleasesQueuedWriters(t *testing.T) {
	const timeout, margin = 300 * time.Millisecond, 4 * time.Second
	// The functions in which the writers wait, and how many are there with the stalled one alone.
	queues := map[string]struct {
		function string
		stalled  int
	}{
		"websocket": {"websocket.(*messageConn).write(", 1},
		"polling":   {"payload.(*Payload).getFlush(", 0},
	}
	for _, name := range []string{"websocket", "polling"} {
		for _, ping := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/ping=%v", name, ping), func(t *testing.T) {
				conn, held, peer := stalledConn(t, name, timeout)
				rec := logtest.NewRecorder()
				params := transport.ConnParameters{PingInterval: time.Hour, PingTimeout: time.Hour}
				s, err := New(conn, "sid1", name, params, slog.New(rec))
				require.NoError(t, err)
				logged(s, rec)
				t.Cleanup(func() { _ = s.Close() })
				s.opened = time.Now() // as InitSession, without an OPEN ahead of the stalled write
				read := readUntilError(s)
				write := func(size int) <-chan error {
					errs := make(chan error, 1)
					go func() {
						w, err := s.NextWriter(frame.String)
						if err == nil {
							_, _ = w.Write(bytes.Repeat([]byte("a"), size))
							err = w.Close()
						}
						errs <- err
					}()
					return errs
				}
				stalled := write(1 << 10)
				require.NoError(t, peer.SetReadDeadline(time.Now().Add(hang)))
				_, err = io.ReadFull(peer, make([]byte, 64))
				require.NoError(t, err)

				var waiters []<-chan error
				if ping {
					pinged := make(chan error, 1)
					go func() { s.ping(); pinged <- io.EOF }() // ping reports nothing: EOF marks its return
					waiters = append(waiters, pinged)
				}
				waiters = append(waiters, write(1), read)
				queue := queues[name]
				require.Eventually(t, func() bool {
					_, stacks := libraryGoroutines()
					return strings.Count(stacks, queue.function) == queue.stalled+len(waiters)-1 // all but the reader
				}, hang, time.Millisecond, "the writers do not wait behind the stalled one")
				require.NoError(t, held.release())

				bound := time.After(timeout + margin)
				select {
				case err := <-stalled:
					require.ErrorIs(t, err, os.ErrDeadlineExceeded)
				case <-bound:
					t.Fatal("the stalled write is not bounded")
				}
				for i, w := range waiters {
					select {
					case err := <-w:
						require.Error(t, err)
					case <-bound:
						t.Fatalf("waiter %d of %d (PING first when sent, then a writer, the reader) still blocked", i+1, len(waiters))
					}
				}
				require.Equal(t, "transport error", closeRecord(t, rec)["reason"])
			})
		}
	}
}
