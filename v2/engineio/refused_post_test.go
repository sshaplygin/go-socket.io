package engineio_test

import (
	"bufio"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// finConn is the server's end of a pipe. Like a FIN, CloseWrite ends the reads of the client at once;
// net/http closes the connection only 500 ms later when it has not read a body to its end.
type finConn struct{ net.Conn }

func (c finConn) CloseWrite() error { return c.Close() }

// TestUnfinishedPostEnds: a client sends a part of the body of a POST that the server refuses, and no
// more. The connection ends at the read deadline of the session or earlier at that of
// http.Server.ReadTimeout; for a request that no session gets at that of ReadTimeout, or without one
// PingInterval + PingTimeout after the request. After that
// http.Server.Shutdown has nothing to wait for. The test watches the connection, because net/http reads
// the rest of the body after the handler has returned.
func TestUnfinishedPostEnds(t *testing.T) {
	const later = 100 * ms // the POST, after OPEN; PingInterval + PingTimeout is 700 ms
	const body = "Content-Length: 50\r\n\r\n4a"
	for _, tc := range []struct {
		name   string
		query  string // SID stands for that of the session
		post   string // the rest of the head, and the body; body when empty
		before func(*engineio.Server, engineio.Conn, *pipePeer)
		status int
		ends   time.Duration // after OPEN; without ReadTimeout PingInterval + PingTimeout after the POST when zero
	}{
		{name: "overlap", status: http.StatusBadRequest, ends: 700 * ms,
			before: func(_ *engineio.Server, _ engineio.Conn, p *pipePeer) {
				first := p.dial()
				_, _ = io.WriteString(first, "POST "+p.path+" HTTP/1.1\r\nHost: pipe\r\n"+body)
				go func() { _, _ = io.Copy(io.Discard, first) }()
				time.Sleep(10 * ms) // the server reads its body
			}},
		{name: "chunked, over the limit", post: "Transfer-Encoding: chunked\r\n\r\nc8\r\n4" + strings.Repeat("a", 150),
			status: http.StatusRequestEntityTooLarge, ends: 700 * ms},
		{name: "content type", post: "Content-Type: application/octet-stream\r\n" + body, status: http.StatusBadRequest, ends: 700 * ms},
		{name: "session closed", status: http.StatusBadRequest, ends: 700 * ms,
			before: func(_ *engineio.Server, c engineio.Conn, _ *pipePeer) { _ = c.Close() }},
		{name: "unknown session", query: "EIO=4&transport=polling&sid=none", status: http.StatusBadRequest},
		{name: "protocol version", query: "EIO=3&transport=polling&sid=SID", status: http.StatusBadRequest},
		{name: "transport", query: "EIO=4&transport=none&sid=SID", status: http.StatusBadRequest},
		{name: "checker", query: "EIO=4&transport=polling&sid=SID&refuse=1", status: http.StatusForbidden},
		{name: "no session", query: "EIO=4&transport=polling", status: http.StatusBadRequest},
		{name: "server closed", query: "EIO=4&transport=polling", status: http.StatusServiceUnavailable,
			before: func(s *engineio.Server, _ engineio.Conn, _ *pipePeer) { _ = s.Close() }},
		{name: "upgrade, origin", query: "EIO=4&transport=websocket&sid=SID", post: "Origin: http://other\r\n" + body,
			status: http.StatusForbidden},
		{name: "upgraded", status: http.StatusBadRequest,
			before: func(_ *engineio.Server, c engineio.Conn, p *pipePeer) {
				p.do(waitStep{text: probe})
				p.do(waitStep{text: upgrade})
				time.Sleep(10 * ms) // the switch
			}},
	} {
		for _, readTimeout := range []time.Duration{0, 200 * ms, time.Second} {
			ends := tc.ends
			switch {
			case ends == 0 && readTimeout > 0:
				ends = later + readTimeout
			case ends == 0:
				ends = later + 700*ms
			case readTimeout > 0:
				ends = min(ends, later+readTimeout)
			}
			t.Run(tc.name+", ReadTimeout "+readTimeout.String(), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					srv := engineio.NewServer(&engineio.Options{PingInterval: 300 * ms, PingTimeout: 400 * ms,
						Logger:     slog.New(slog.DiscardHandler),
						Transports: []transport.Transport{&polling.Transport{MaxPayload: 100}, &websocket.Transport{}},
						RequestChecker: func(r *http.Request) (http.Header, error) {
							if r.URL.Query().Has("refuse") {
								return nil, errors.New("refused")
							}
							return nil, nil
						}})
					ln := make(pipeListener)
					web := &http.Server{Handler: srv, ReadTimeout: readTimeout}
					go func() { _ = web.Serve(ln) }()
					peer := &pipePeer{ln: ln, polling: true}
					stop := sync.OnceFunc(func() { close(ln) })
					defer func() { _ = srv.Close(); synctest.Wait(); stop(); _ = web.Close(); peer.close() }()
					peer.open(t, true)
					opened := time.Now()
					conn, err := srv.Accept()
					require.NoError(t, err)
					go func() { _ = readAll(conn) }()
					time.Sleep(time.Until(opened.Add(later)))
					if tc.before != nil {
						tc.before(srv, conn, peer)
					}

					path, post := peer.path, tc.post
					if tc.query != "" {
						_, sid, _ := strings.Cut(peer.path, "sid=")
						path = "/?" + strings.Replace(tc.query, "SID", sid, 1)
					}
					if post == "" {
						post = body
					}
					c, server := net.Pipe()
					defer func() { _ = c.Close() }()
					ln <- finConn{server}
					require.NoError(t, c.SetReadDeadline(time.Now().Add(10*time.Second)))
					go func() { _, _ = io.WriteString(c, "POST "+path+" HTTP/1.1\r\nHost: pipe\r\n"+post) }()
					answer := bufio.NewReader(c)
					resp, err := http.ReadResponse(answer, nil)
					require.NoError(t, err)
					require.Equal(t, tc.status, resp.StatusCode)
					_, err = io.Copy(io.Discard, answer)
					require.NoError(t, err)
					require.InDelta(t, ends.Milliseconds(), time.Since(opened).Milliseconds(), 40)

					time.Sleep(time.Second) // the other connections of the client
					require.NoError(t, srv.Close())
					stop()
					start := time.Now()
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()
					require.NoError(t, web.Shutdown(ctx))
					require.Less(t, time.Since(start), time.Second)
				})
			})
		}
	}
}

// TestSlowHeadEndsAtReadTimeout: http.Server.ReadTimeout counts from the start of a request, also when its
// head comes slowly and the server refuses it.
func TestSlowHeadEndsAtReadTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := engineio.NewServer(&engineio.Options{PingInterval: 300 * ms, PingTimeout: 400 * ms})
		ln := make(pipeListener)
		web := &http.Server{Handler: srv, ReadTimeout: time.Second}
		go func() { _ = web.Serve(ln) }()
		c, server := net.Pipe()
		defer func() { _, _ = srv.Close(), c.Close(); close(ln); _ = web.Close(); time.Sleep(time.Second) }()
		ln <- finConn{server}
		start := time.Now()
		require.NoError(t, c.SetDeadline(start.Add(10*time.Second)))
		_, err := io.WriteString(c, "POST /?EIO=4&transport=polling&sid=none HTTP/1.1\r\n")
		require.NoError(t, err)
		time.Sleep(900 * ms)
		_, err = io.WriteString(c, "Host: pipe\r\nContent-Length: 50\r\n\r\n4a")
		require.NoError(t, err)
		answer, err := io.ReadAll(c)
		require.NoError(t, err)
		require.Contains(t, string(answer), "400 Bad Request")
		require.InDelta(t, 1000, time.Since(start).Milliseconds(), 40)
	})
}
