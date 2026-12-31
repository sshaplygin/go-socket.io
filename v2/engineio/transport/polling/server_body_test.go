package polling

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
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
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := web.Shutdown(ctx); err != nil {
			t.Errorf("a request remains: %v", err)
			_ = web.Close()
		}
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
				time.Sleep(10 * time.Millisecond) // the server reads its body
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
					require.NoError(t, c.SetReadDeadline(start.Add(10*time.Second)))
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

// TestServerRequestBodyTimeout: RequestBodyTimeout bounds the time of a body, however steadily it arrives,
// beside the read deadline of the session, of which the earlier one ends the read. The body has one
// byte every 50 ms; the test watches the connection. The answer to the timeout is that of the Node server.
func TestServerRequestBodyTimeout(t *testing.T) {
	const step, slack = 50 * time.Millisecond, 40
	for _, tc := range []struct {
		name     string
		timeout  time.Duration
		deadline time.Duration // of the session
		moved    time.Duration // the deadline that the session has 100 ms after the start
		bytes    int
		readTime time.Duration // http.Server.ReadTimeout
		head     string
		closed   bool // the session closes 100 ms after the start
		paused   bool // an upgrade pauses the connection 100 ms after the start

		ends   time.Duration // the connection, or the answer when the body is complete
		status int
	}{
		{name: "still arriving", timeout: 300 * time.Millisecond, deadline: time.Hour, bytes: 1000,
			ends: 300 * time.Millisecond, status: http.StatusRequestTimeout},
		{name: "still arriving, longer than ReadTimeout", timeout: 300 * time.Millisecond, deadline: time.Hour, bytes: 1000,
			readTime: 100 * time.Millisecond, ends: 300 * time.Millisecond, status: http.StatusRequestTimeout},
		{name: "complete just before it", timeout: 300 * time.Millisecond, deadline: time.Hour, bytes: 6,
			ends: 250 * time.Millisecond, status: http.StatusOK},
		{name: "no timeout", timeout: -1, deadline: 40 * time.Second, bytes: 10000, // longer than the default
			ends: 40 * time.Second, status: http.StatusBadRequest},
		{name: "default", deadline: time.Hour, bytes: 10000, ends: 30 * time.Second, status: http.StatusRequestTimeout},
		{name: "deadline first", timeout: 400 * time.Millisecond, deadline: 200 * time.Millisecond, bytes: 1000,
			ends: 200 * time.Millisecond, status: http.StatusBadRequest},
		{name: "deadline first, moved but still first", timeout: 400 * time.Millisecond, deadline: 200 * time.Millisecond,
			moved: 300 * time.Millisecond, bytes: 1000, ends: 300 * time.Millisecond, status: http.StatusBadRequest},
		{name: "deadline first, moved behind the timeout", timeout: 400 * time.Millisecond, deadline: 200 * time.Millisecond,
			moved: 700 * time.Millisecond, bytes: 1000, ends: 400 * time.Millisecond, status: http.StatusRequestTimeout},
		{name: "timeout first, deadline moved", timeout: 300 * time.Millisecond, deadline: 400 * time.Millisecond,
			moved: 700 * time.Millisecond, bytes: 1000, ends: 300 * time.Millisecond, status: http.StatusRequestTimeout},
		{name: "refused", timeout: 300 * time.Millisecond, deadline: time.Hour, bytes: 1000,
			head: "Content-Type: application/octet-stream\r\n", ends: 300 * time.Millisecond, status: http.StatusBadRequest},
		{name: "refused, no timeout", timeout: -1, deadline: 600 * time.Millisecond, bytes: 1000,
			head: "Content-Type: application/octet-stream\r\n", ends: 600 * time.Millisecond, status: http.StatusBadRequest},
		{name: "session closed", timeout: 300 * time.Millisecond, deadline: time.Hour, bytes: 1000, closed: true,
			ends: 300 * time.Millisecond, status: http.StatusRequestTimeout},
		{name: "paused by an upgrade", timeout: 300 * time.Millisecond, deadline: time.Hour, bytes: 1000, paused: true,
			ends: 300 * time.Millisecond, status: http.StatusRequestTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				conn := newServerConn(&Transport{RequestBodyTimeout: tc.timeout}, httptest.NewRequest(http.MethodGet, "/", nil))
				defer func() { _ = conn.Close() }()
				handled := make(chan time.Time, 1)
				ln := servePipe(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					conn.ServeHTTP(w, r)
					handled <- time.Now()
				}), tc.readTime)
				start := time.Now()
				require.NoError(t, conn.SetReadDeadline(start.Add(tc.deadline)))
				var got string
				var failure error
				var wg sync.WaitGroup
				wg.Go(func() {
					for {
						_, _, r, err := conn.NextReader()
						if err != nil {
							failure = err
							return
						}
						data, _ := io.ReadAll(r)
						got = string(data)
						_ = r.Close()
					}
				})
				c := ln.dial()
				defer func() { _ = c.Close() }()
				require.NoError(t, c.SetReadDeadline(start.Add(time.Minute)))
				body := "4" + strings.Repeat("a", tc.bytes-1)
				wg.Go(func() {
					_, err := fmt.Fprintf(c, "POST / HTTP/1.1\r\nHost: x\r\n%sContent-Length: %d\r\n\r\n%s", tc.head, tc.bytes, body[:1])
					for i := 1; i < tc.bytes && err == nil; i++ {
						time.Sleep(step)
						_, err = io.WriteString(c, body[i:i+1])
					}
				})
				wg.Go(func() {
					time.Sleep(100 * time.Millisecond)
					if tc.moved > 0 {
						_ = conn.SetReadDeadline(start.Add(tc.moved))
					}
					if tc.closed {
						_ = conn.Close()
					}
					if tc.paused {
						conn.Pause()
					}
				})
				answers := bufio.NewReader(c)
				resp, err := http.ReadResponse(answers, nil)
				require.NoError(t, err)
				_, err = io.Copy(io.Discard, resp.Body)
				require.NoError(t, err)
				if tc.status != http.StatusOK {
					_, err = io.Copy(io.Discard, answers)
					require.NoError(t, err, "the end of the connection")
				}
				require.InDelta(t, tc.ends.Milliseconds(), time.Since(start).Milliseconds(), slack)
				require.Equal(t, tc.status, resp.StatusCode)
				if tc.head == "" { // a refused body is read by net/http, after the handler
					require.InDelta(t, tc.ends.Milliseconds(), (<-handled).Sub(start).Milliseconds(), slack)
				}
				ended := conn.Closed() && !tc.closed
				_, _ = conn.Close(), c.Close()
				wg.Wait()
				require.Equal(t, tc.status != http.StatusOK && tc.head == "" && !tc.closed && !tc.paused, ended, "the session")
				if tc.status == http.StatusOK {
					require.Equal(t, body[1:], got)
				} else if ended && tc.status == http.StatusRequestTimeout {
					require.ErrorIs(t, failure, errBodyTimeout)
				}
			})
		})
	}
}

// TestServerRequestBodyTimeoutPlainWriter: a ResponseWriter that does not support SetReadDeadline leaves
// http.Server.ReadTimeout in force, which then is the only bound.
func TestServerRequestBodyTimeoutPlainWriter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := newServerConn(&Transport{RequestBodyTimeout: 100 * time.Millisecond}, httptest.NewRequest(http.MethodGet, "/", nil))
		defer func() { _ = conn.Close() }()
		ln := servePipe(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn.ServeHTTP(plainWriter{w}, r)
		}), 300*time.Millisecond)
		start := time.Now()
		require.NoError(t, conn.SetReadDeadline(start.Add(time.Hour)))
		c := ln.dial()
		require.NoError(t, c.SetReadDeadline(start.Add(10*time.Second)))
		status, err := postEnd(c, "Content-Length: 50", "4a")
		require.NoError(t, err)
		require.Equal(t, http.StatusBadRequest, status)
		require.InDelta(t, 300, time.Since(start).Milliseconds(), 40)
	})
}

// TestServerReplacedBody: a middleware gives the handler another Request.Body, whose end is not that of
// the request, and the client stops before the end of the request. The POST has its answer, but the
// connection still ends in time: net/http reads the rest of the request before the answer leaves.
func TestServerReplacedBody(t *testing.T) {
	limited := func(r *http.Request) { r.Body = io.NopCloser(io.LimitReader(r.Body, 3)) }
	readFirst := func(r *http.Request) {
		b, _ := io.ReadAll(io.LimitReader(r.Body, 3))
		r.Body = io.NopCloser(bytes.NewReader(b))
	}
	readAll := func(r *http.Request) { // ignores the error of ReadTimeout
		b, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(b))
	}
	for _, tc := range []struct {
		name    string
		replace func(*http.Request)
		timeout time.Duration
		reads   []time.Duration // of http.Server.ReadTimeout
		head    string
		status  int
		ends    time.Duration // the read deadline of the session is 600 ms
	}{
		{name: "limited", replace: limited, reads: []time.Duration{0, 200 * time.Millisecond, 5 * time.Second},
			status: http.StatusOK, ends: 600 * time.Millisecond},
		{name: "limited, timeout", replace: limited, reads: []time.Duration{0, 5 * time.Second}, timeout: 300 * time.Millisecond,
			status: http.StatusOK, ends: 300 * time.Millisecond},
		{name: "read before", replace: readFirst, reads: []time.Duration{0, 5 * time.Second}, status: http.StatusOK, ends: 600 * time.Millisecond},
		{name: "read until ReadTimeout", replace: readAll, reads: []time.Duration{200 * time.Millisecond},
			status: http.StatusOK, ends: 600 * time.Millisecond},
		{name: "limited, malformed", replace: func(r *http.Request) { r.Body = io.NopCloser(io.LimitReader(r.Body, 0)) },
			reads: []time.Duration{0, 5 * time.Second}, status: http.StatusBadRequest, ends: 600 * time.Millisecond},
		{name: "limited, refused", replace: limited, reads: []time.Duration{0, 5 * time.Second}, head: "Content-Type: application/octet-stream\r\n",
			status: http.StatusBadRequest, ends: 600 * time.Millisecond},
	} {
		for _, readTimeout := range tc.reads {
			t.Run(tc.name+", ReadTimeout "+readTimeout.String(), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					conn := newServerConn(&Transport{RequestBodyTimeout: tc.timeout}, httptest.NewRequest(http.MethodGet, "/", nil))
					defer func() { _ = conn.Close() }()
					ln := servePipe(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						tc.replace(r)
						conn.ServeHTTP(w, r)
					}), readTimeout)
					start := time.Now()
					require.NoError(t, conn.SetReadDeadline(start.Add(600*time.Millisecond)))
					go func() {
						if _, _, r, err := conn.NextReader(); err == nil {
							_ = r.Close()
						}
					}()
					c := ln.dial()
					require.NoError(t, c.SetReadDeadline(start.Add(10*time.Second)))
					status, err := postEnd(c, tc.head+"Content-Length: 50", "4abcd")
					require.NoError(t, err)
					require.Equal(t, tc.status, status)
					require.InDelta(t, tc.ends.Milliseconds(), time.Since(start).Milliseconds(), 40)
				})
			})
		}
	}
}

// lateEnd is a body whose end reaches the handler later than the server has read it.
type lateEnd struct {
	io.ReadCloser
	by time.Duration
}

func (b lateEnd) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err == io.EOF {
		time.Sleep(b.by)
	}
	return n, err
}

// TestServerBodyEndsAtBound: when net/http has the whole body it reads the connection, and a deadline that
// passes then cancels the context of the connection, so of its next request, which can be the poll of
// another session behind a proxy. A POST whose bound passes at that moment therefore does not get
// 200, and its answer ends the connection, as does one that comes just before the bound.
func TestServerBodyEndsAtBound(t *testing.T) {
	for _, tc := range []struct {
		name     string
		timeout  time.Duration
		deadline time.Duration
		readTime time.Duration // http.Server.ReadTimeout
		status   int
		ends     bool // the connection
	}{
		{"timeout passes", 100 * time.Millisecond, time.Hour, 0, http.StatusRequestTimeout, true},
		{"deadline passes", time.Hour, 100 * time.Millisecond, 0, http.StatusBadRequest, true},
		{"just before the timeout", 300 * time.Millisecond, time.Hour, 0, http.StatusOK, true},
		{"long before it", 5 * time.Second, time.Hour, 0, http.StatusOK, false},
		{"long before it, longer than ReadTimeout", 5 * time.Second, time.Hour, 100 * time.Millisecond, http.StatusOK, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				conn := newServerConn(&Transport{RequestBodyTimeout: tc.timeout}, httptest.NewRequest(http.MethodGet, "/", nil))
				defer func() { _ = conn.Close() }()
				ln := servePipe(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodGet {
						require.NoError(t, r.Context().Err(), "the context of the next request")
						return
					}
					r.Body = lateEnd{r.Body, 200 * time.Millisecond}
					conn.ServeHTTP(w, r)
				}), tc.readTime)
				require.NoError(t, conn.SetReadDeadline(time.Now().Add(tc.deadline)))
				go func() {
					if _, _, r, err := conn.NextReader(); err == nil {
						_ = r.Close()
					}
				}()
				c := ln.dial()
				defer func() { _ = c.Close() }()
				require.NoError(t, c.SetDeadline(time.Now().Add(10*time.Second)))
				answers := bufio.NewReader(c)
				_, err := io.WriteString(c, "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 2\r\n\r\n4a")
				require.NoError(t, err)
				resp, err := http.ReadResponse(answers, nil)
				require.NoError(t, err)
				_, err = io.Copy(io.Discard, resp.Body)
				require.NoError(t, err)
				require.Equal(t, tc.status, resp.StatusCode)
				require.Equal(t, tc.ends, resp.Close)
				if tc.ends {
					return
				}
				_, err = io.WriteString(c, "GET / HTTP/1.1\r\nHost: x\r\n\r\n")
				require.NoError(t, err)
				resp, err = http.ReadResponse(answers, nil)
				require.NoError(t, err)
				require.Equal(t, http.StatusOK, resp.StatusCode)
			})
		})
	}
}
