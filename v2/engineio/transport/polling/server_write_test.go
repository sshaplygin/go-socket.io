package polling

import (
	"bytes"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal/splitwrite"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
)

// gatedResponse is a ResponseWriter whose first Write blocks until release is closed;
// it counts the Header and WriteHeader calls made after that Write started.
type gatedResponse struct {
	header  http.Header
	started chan struct{}
	release chan struct{}
	wrote   atomic.Bool
	late    atomic.Int32
}

func (w *gatedResponse) Header() http.Header {
	if w.wrote.Load() {
		w.late.Add(1)
	}
	return w.header
}

func (w *gatedResponse) WriteHeader(int) { w.Header() }
func (w *gatedResponse) Write(p []byte) (int, error) {
	if w.wrote.CompareAndSwap(false, true) {
		close(w.started)
		<-w.release
	}
	return len(p), nil
}

// TestServerGetFlushErrorDuringWrite checks that when the write deadline passes while the
// session writer is writing to the response, the GET handler neither returns before
// the Write ends nor starts a second response after the partial one.
func TestServerGetFlushErrorDuringWrite(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/?transport=polling", nil)
	conn := newServerConn(Default, req)
	w := &gatedResponse{header: http.Header{}, started: make(chan struct{}), release: make(chan struct{})}

	deadline := time.Now().Add(100 * time.Millisecond)
	require.NoError(t, conn.SetWriteDeadline(deadline))

	go func() {
		if nw, err := conn.NextWriter(frame.String, packet.MESSAGE); err == nil {
			_, _ = nw.Write([]byte("hello"))
			_ = nw.Close()
		}
	}()

	served := make(chan struct{})
	go func() {
		defer close(served)
		conn.ServeHTTP(w, req)
	}()

	<-w.started // the deadline passes while the writer is inside w.Write
	select {
	case <-served:
		t.Error("ServeHTTP returned while the session writer was still writing")
	case <-time.After(time.Until(deadline) + 100*time.Millisecond):
	}
	close(w.release)
	<-served

	assert.Zero(t, w.late.Load(), "the handler used the ResponseWriter after the response was started")
}

// TestServerBodyWriteDeadline: the write of a poll response body is bounded by
// WriteTimeout, by an earlier deadline set through SetWriteDeadline, which bounds the
// wait for the poll as well, and by a shorter http.Server.WriteTimeout, which the
// transport never extends: a body written after that deadline fails at once. The client
// sends a GET and reads one byte; a 16 MiB body, written in parts (splitwrite.Listener),
// exceeds what the loopback socket buffers hold. The writer fails within the bound plus a
// 3 s margin, below the 10 s default, from the start of the body write. The client sees that
// start: it waits for the first byte, or for the end of the connection when the deadline
// passed before the write. What the writer does before, on a body of 16 MiB, takes as long
// as the machine needs and has no bound of the transport.
//
// The deadline of SetWriteDeadline is set once the poll waits and the packet is ready,
// just before the hand-over, so that it normally passes during the body write. On a
// loaded host it can pass during the hand-over: the writer then fails with the same
// error (payload TestFlushOutDeadlineFailsHeldWriters).
func TestServerBodyWriteDeadline(t *testing.T) {
	const bound, margin = 300 * time.Millisecond, 3 * time.Second
	body := bytes.Repeat([]byte("a"), 16<<20)
	for _, tc := range []struct {
		name          string
		tr            *Transport
		deadline      bool
		server, delay time.Duration // http.Server.WriteTimeout; the wait before the write
	}{
		{"WriteTimeout", &Transport{WriteTimeout: bound}, false, 0, 0},
		{"earlier deadline", &Transport{}, true, 0, 0},
		{"server WriteTimeout", &Transport{}, false, bound, 0},
		{"server WriteTimeout passed", &Transport{}, false, bound, 2 * bound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := newServerConn(tc.tr, httptest.NewRequest(http.MethodGet, "/", nil))
			t.Cleanup(func() { _ = conn.Close() })
			srv := httptest.NewUnstartedServer(conn)
			srv.Listener = splitwrite.Listener(srv.Listener)
			srv.Config.WriteTimeout = tc.server
			srv.Start()
			t.Cleanup(srv.Close)
			start := time.Now()
			type result struct {
				err   error
				since time.Time // the bound of the case starts no earlier
			}
			written := make(chan result, 1)
			go func() {
				res := result{since: start}
				w, err := conn.NextWriter(frame.String, packet.MESSAGE) // returns once the poll waits
				if err == nil {
					time.Sleep(tc.delay)
					_, _ = w.Write(body)
					if tc.deadline {
						res.since = time.Now()
						_ = conn.SetWriteDeadline(res.since.Add(bound)) // always nil
					}
					err = w.Close()
				}
				res.err = err
				written <- res
			}()
			c, err := net.Dial("tcp", srv.Listener.Addr().String())
			require.NoError(t, err)
			t.Cleanup(func() { _ = c.Close() })
			_, err = io.WriteString(c, "GET /?transport=polling HTTP/1.1\r\nHost: x\r\n\r\n")
			require.NoError(t, err)
			require.NoError(t, c.SetReadDeadline(time.Now().Add(30*time.Second)))
			_, err = c.Read(make([]byte, 1))
			require.NotErrorIs(t, err, os.ErrDeadlineExceeded, "the body write has not started")

			select {
			case res := <-written:
				require.ErrorIs(t, res.err, os.ErrDeadlineExceeded)
				require.GreaterOrEqual(t, time.Since(res.since), bound)
			case <-time.After(bound + margin):
				t.Fatal("the body write is not bounded")
			}
		})
	}
}

// TestBodyWriteTimeoutResolution: the bound of a poll body write is 10 s from the write
// for a zero WriteTimeout; a negative WriteTimeout gives none, not the default.
func TestBodyWriteTimeoutResolution(t *testing.T) {
	for _, tc := range []struct{ timeout, want time.Duration }{{-1, 0}, {0, 10 * time.Second}} {
		conn := newServerConn(&Transport{WriteTimeout: tc.timeout}, httptest.NewRequest(http.MethodGet, "/", nil))
		start := time.Now()
		d := conn.bodyDeadline()
		require.NoError(t, conn.Close())
		if tc.want == 0 {
			require.True(t, d.IsZero(), "bound %v", d)
		} else {
			require.WithinRange(t, d, start.Add(tc.want), time.Now().Add(tc.want))
		}
	}
}

// TestServerBodyDeadlinePassed: a response body whose bound has already passed when its
// write starts fails every time and nothing of it is sent, as with an armed absolute
// deadline. The deadline of SetWriteDeadline is a second in the past; each POST, on a
// connection of its own, is delivered to the reader, and its "ok" answer never arrives.
// The outcome must not depend on scheduling, so the request is repeated: a past deadline
// set by a timer goroutine that raced the write let about two answers in three through.
func TestServerBodyDeadlinePassed(t *testing.T) {
	conn := newServerConn(&Transport{}, httptest.NewRequest(http.MethodGet, "/", nil))
	t.Cleanup(func() { _ = conn.Close() })
	srv := httptest.NewServer(conn)
	t.Cleanup(srv.Close)
	go func() { // the session's reader; it ends when the cleanup closes conn
		for {
			_, _, r, err := conn.NextReader()
			if err != nil {
				return
			}
			_, _ = io.Copy(io.Discard, r)
			_ = r.Close()
		}
	}()
	require.NoError(t, conn.SetWriteDeadline(time.Now().Add(-time.Second)))

	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: 5 * time.Second}
	for round := range 20 {
		resp, err := client.Post(srv.URL+"/?transport=polling", "text/plain;charset=UTF-8", strings.NewReader("4hi"))
		if err == nil {
			_ = resp.Body.Close()
		}
		require.Error(t, err, "round %d: the answer was sent after its deadline", round)
	}
}

// TestServerPollBodyLengthAndFlush: a poll body is sent with its Content-Length and
// flushed inside the handler, so that the whole write is inside the bound. The body is
// 3 KiB: over the 2 KiB from which net/http sends a body without a length chunked over
// HTTP/1.1, and under the 4 KiB it holds back until the handler returns. The handler
// does not return before the client has read the complete response.
func TestServerPollBodyLengthAndFlush(t *testing.T) {
	const size = 3<<10 + 1 // the packet type and 3 KiB of data
	conn := newServerConn(&Transport{}, httptest.NewRequest(http.MethodGet, "/", nil))
	t.Cleanup(func() { _ = conn.Close() })
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn.ServeHTTP(w, r)
		<-release
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) }) // before srv.Close, which waits for the handler
	go func() {
		if w, err := conn.NextWriter(frame.String, packet.MESSAGE); err == nil {
			_, _ = w.Write(bytes.Repeat([]byte("a"), size-1))
			_ = w.Close()
		}
	}()

	client := srv.Client()
	client.Timeout = 5 * time.Second
	resp, err := client.Get(srv.URL + "/?transport=polling")
	require.NoError(t, err, "no response while the handler runs: the body was not flushed")
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, strconv.Itoa(size), resp.Header.Get("Content-Length"))
	require.Empty(t, resp.TransferEncoding)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Len(t, body, size)
}
