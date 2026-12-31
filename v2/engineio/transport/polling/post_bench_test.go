package polling

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// postWriter is a ResponseWriter that keeps nothing and has the read deadline of a socket, as that of
// net/http.
type postWriter struct {
	net.Conn
	header http.Header
	status int
}

func (w *postWriter) Header() http.Header         { return w.header }
func (w *postWriter) Write(p []byte) (int, error) { return len(p), nil }
func (w *postWriter) WriteHeader(status int)      { w.status = status }

// BenchmarkServerPost is the cost of a polling POST with one message: "handler" of ServeHTTP alone and
// "tcp" of the request and its answer over a connection that stays open, the client included. The
// session has a read deadline, as from its heartbeat.
func BenchmarkServerPost(b *testing.B) {
	bodies := []struct {
		name string
		body []byte
	}{
		{"32B", bytes.Repeat([]byte("4"), 32)},
		{"1MiB", bytes.Repeat([]byte("4"), 1<<20)},
	}
	start := func(b *testing.B) (*serverConn, net.Conn) {
		conn := handshakeConn()
		b.Cleanup(func() { _ = conn.Close() })
		if err := conn.SetReadDeadline(time.Now().Add(time.Hour)); err != nil {
			b.Fatal(err)
		}
		go func() {
			for {
				_, _, r, err := conn.NextReader()
				if err != nil {
					return
				}
				_ = r.Close()
			}
		}()
		srv := httptest.NewServer(conn)
		b.Cleanup(srv.Close)
		c, err := net.Dial("tcp", srv.Listener.Addr().String())
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { _ = c.Close() })
		return conn, c
	}
	for _, bc := range bodies {
		b.Run("handler/"+bc.name, func(b *testing.B) {
			conn, c := start(b)
			w := &postWriter{Conn: c, header: http.Header{}}
			r := pollRequest(http.MethodPost)
			body := bytes.NewReader(bc.body)
			r.Body, r.ContentLength = io.NopCloser(body), int64(len(bc.body))
			b.ReportAllocs()
			for b.Loop() {
				body.Reset(bc.body)
				conn.ServeHTTP(w, r)
				if w.status != 0 {
					b.Fatal("status", w.status)
				}
			}
		})
	}
	for _, bc := range bodies {
		b.Run("tcp/"+bc.name, func(b *testing.B) {
			_, c := start(b)
			request := append(fmt.Appendf(nil, "POST /?transport=polling&EIO=4&sid=abc HTTP/1.1\r\nHost: x\r\nContent-Type: text/plain\r\nContent-Length: %d\r\n\r\n",
				len(bc.body)), bc.body...)
			answers := bufio.NewReader(c)
			b.ReportAllocs()
			for b.Loop() {
				if _, err := c.Write(request); err != nil {
					b.Fatal(err)
				}
				resp, err := http.ReadResponse(answers, nil)
				if err != nil {
					b.Fatal(err)
				}
				if _, err = io.Copy(io.Discard, resp.Body); err != nil || resp.StatusCode != http.StatusOK {
					b.Fatal(resp.Status, err)
				}
			}
		})
	}
}
