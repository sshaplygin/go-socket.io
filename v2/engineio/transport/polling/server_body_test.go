package polling

import (
	"bufio"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

// pipeServer is the listener of an http.Server on net.Pipe, whose deadlines have the clock of a
// synctest bubble.
type pipeServer chan net.Conn

func (l pipeServer) Accept() (net.Conn, error) {
	c, ok := <-l
	if !ok {
		return nil, net.ErrClosed
	}
	return c, nil
}

func (l pipeServer) Close() error   { return nil }
func (l pipeServer) Addr() net.Addr { return &net.TCPAddr{} }

// finConn is the end of the server. Like a FIN, CloseWrite ends the reads of the client at once;
// net/http closes the connection only 500 ms later when it has not read a body to its end.
type finConn struct{ net.Conn }

func (c finConn) CloseWrite() error { return c.Close() }

func (l pipeServer) dial() net.Conn {
	client, server := net.Pipe()
	l <- finConn{server}
	return client
}

// servePipe serves h until the end of the test, when every connection has ended.
func servePipe(t *testing.T, h http.Handler, readTimeout time.Duration) pipeServer {
	ln := make(pipeServer)
	web := &http.Server{Handler: h, ReadTimeout: readTimeout}
	served := make(chan struct{})
	go func() { defer close(served); _ = web.Serve(ln) }()
	t.Cleanup(func() {
		close(ln)
		<-served
		require.NoError(t, web.Shutdown(context.Background()))
	})
	return ln
}

// postEnd sends a POST and no more, and returns the status of the answer when the server has ended
// the connection.
func postEnd(c net.Conn, head, body string) (int, error) {
	defer func() { _ = c.Close() }()
	go func() { // fails when the server does not read all of it
		_, _ = io.WriteString(c, "POST /?transport=polling HTTP/1.1\r\nHost: x\r\n"+head+"\r\n\r\n"+body)
	}()
	r := bufio.NewReader(c)
	resp, err := http.ReadResponse(r, nil)
	if err != nil {
		return 0, err
	}
	_, err = io.Copy(io.Discard, r)
	return resp.StatusCode, err
}

// plainWriter is the ResponseWriter of a middleware that has no Unwrap method.
type plainWriter struct{ w http.ResponseWriter }

func (w plainWriter) Header() http.Header         { return w.w.Header() }
func (w plainWriter) Write(b []byte) (int, error) { return w.w.Write(b) }
func (w plainWriter) WriteHeader(status int)      { w.w.WriteHeader(status) }

// TestServerUnfinishedPostEnds: a client sends a part of the body of a POST and no more. Whatever the
// answer is, the server ends the connection at the read deadline of the session, 600 ms, or at that of
// http.Server.ReadTimeout when it is earlier and the body has been refused. The test watches the
// connection: over HTTP/1.1 net/http reads the rest of a refused body after the handler has returned.
func TestServerUnfinishedPostEnds(t *testing.T) {
	const deadline = 600 * time.Millisecond
	const unfinished = "Content-Length: 50"
	for _, tc := range []struct {
		name       string
		head, body string
		before     func(*serverConn, pipeServer) // the POST
		during     func(*serverConn)             // 100 ms after its start
		inOrigin   func(*serverConn)             // during its CheckOrigin
		plain      bool                          // the ResponseWriter does not support SetReadDeadline
		accepted   bool                          // the session waits for the whole body
		status     int
	}{
		{name: "overlap", head: unfinished, body: "4a", status: http.StatusBadRequest,
			before: func(_ *serverConn, ln pipeServer) {
				c := ln.dial()
				go func() { _, _ = postEnd(c, unfinished, "4a") }()
				synctest.Wait() // the server reads its body
			}},
		{name: "chunked, over the limit", head: "Transfer-Encoding: chunked", body: "c8\r\n4" + strings.Repeat("a", 150), status: http.StatusRequestEntityTooLarge},
		{name: "announced, over the limit", head: "Content-Length: 200", body: "4a", status: http.StatusRequestEntityTooLarge},
		{name: "content type", head: unfinished + "\r\nContent-Type: application/octet-stream", body: "4a", status: http.StatusBadRequest},
		{name: "paused by an upgrade", head: unfinished, body: "4a", status: http.StatusBadRequest,
			before: func(c *serverConn, _ pipeServer) { c.Pause() }},
		{name: "closed", head: unfinished, body: "4a", status: http.StatusBadRequest,
			before: func(c *serverConn, _ pipeServer) { _ = c.Close() }},
		{name: "closed after the check of ServeHTTP", head: unfinished, body: "4a", status: http.StatusBadRequest,
			inOrigin: func(c *serverConn) { _ = c.Close() }},
		{name: "stalled", head: unfinished, body: "4a", accepted: true, status: http.StatusBadRequest},
		{name: "stalled, closed", head: unfinished, body: "4a", accepted: true, status: http.StatusBadRequest,
			during: func(c *serverConn) { _ = c.Close() }},
		{name: "stalled, paused", head: unfinished, body: "4a", accepted: true, status: http.StatusBadRequest,
			during: func(c *serverConn) { c.Pause() }},
		{name: "content type, no SetReadDeadline", plain: true, head: unfinished + "\r\nContent-Type: application/octet-stream", body: "4a",
			status: http.StatusBadRequest},
		{name: "stalled, no SetReadDeadline", plain: true, head: unfinished, body: "4a", status: http.StatusBadRequest},
	} {
		for _, readTimeout := range []time.Duration{0, 200 * time.Millisecond, time.Second} {
			want := deadline
			if readTimeout > 0 && (tc.plain || !tc.accepted && readTimeout < deadline) {
				want = readTimeout
			}
			if tc.plain && readTimeout == 0 {
				continue // nothing bounds it
			}
			t.Run(tc.name+", ReadTimeout "+readTimeout.String(), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					var conn *serverConn
					conn = newServerConn(&Transport{MaxPayload: 100, CheckOrigin: func(*http.Request) bool {
						if tc.inOrigin != nil {
							tc.inOrigin(conn)
						}
						return true
					}}, httptest.NewRequest(http.MethodGet, "/", nil))
					defer func() { _ = conn.Close() }()
					ln := servePipe(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						if tc.plain {
							w = plainWriter{w}
						}
						conn.ServeHTTP(w, r)
					}), readTimeout)
					start := time.Now()
					require.NoError(t, conn.SetReadDeadline(start.Add(deadline)))
					if tc.before != nil {
						tc.before(conn, ln)
					}
					var wg sync.WaitGroup
					if tc.during != nil {
						wg.Go(func() { time.Sleep(100 * time.Millisecond); tc.during(conn) })
					}
					c := ln.dial()
					giveUp := time.AfterFunc(10*time.Second, func() { _ = c.Close() })
					defer giveUp.Stop()
					status, err := postEnd(c, tc.head, tc.body)
					ended := time.Since(start)
					wg.Wait()
					require.NoError(t, err, "the server has not ended the connection after %v", ended)
					require.InDelta(t, want.Milliseconds(), ended.Milliseconds(), 40)
					require.Equal(t, tc.status, status)
				})
			})
		}
	}
}

// TestServerRefusedPostKeepsConnection: the deadline of a refused body, whose rest arrives in time,
// does not reach the next request of the connection.
func TestServerRefusedPostKeepsConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := handshakeConn()
		defer func() { _ = conn.Close() }()
		ln := servePipe(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/other" {
				_, _ = io.Copy(w, r.Body)
				return
			}
			conn.ServeHTTP(w, r)
		}), 0)
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(200*time.Millisecond)))
		c := ln.dial()
		defer func() { _ = c.Close() }()
		answers := bufio.NewReader(c)
		answer := func(status int) string {
			resp, err := http.ReadResponse(answers, nil)
			require.NoError(t, err)
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.Equal(t, status, resp.StatusCode)
			return string(body)
		}
		write := func(s string) {
			_, err := io.WriteString(c, s)
			require.NoError(t, err)
		}
		write("POST / HTTP/1.1\r\nHost: x\r\nContent-Type: application/octet-stream\r\nContent-Length: 4\r\n\r\n4a")
		time.Sleep(100 * time.Millisecond)
		write("bc")
		answer(http.StatusBadRequest)
		write("POST /other HTTP/1.1\r\nHost: x\r\nContent-Length: 4\r\n\r\nab")
		time.Sleep(time.Second)
		write("cd")
		require.Equal(t, "abcd", answer(http.StatusOK))
	})
}
