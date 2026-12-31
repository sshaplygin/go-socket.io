package polling

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
)

// TestServerGetV4Body checks the wire form of a poll response: text/plain, a binary
// packet as base64 behind 'b', and no JSONP wrapper for the removed j parameter.
func TestServerGetV4Body(t *testing.T) {
	var scValue atomic.Value
	conn := make(chan transport.Conn, 1)

	handler := func(w http.ResponseWriter, r *http.Request) {
		c := scValue.Load()
		if c == nil {
			co, err := Default.Accept(w, r)
			require.NoError(t, err)
			scValue.Store(co)
			c = co
			conn <- co
		}
		c.(http.Handler).ServeHTTP(w, r)
	}
	httpSvr := httptest.NewServer(http.HandlerFunc(handler))
	defer httpSvr.Close()

	go func() {
		sc := <-conn
		for _, p := range []struct {
			ft   frame.Type
			data string
		}{{frame.Binary, "hello"}, {frame.String, "world"}} {
			w, err := sc.NextWriter(p.ft, packet.MESSAGE)
			if !assert.NoError(t, err) {
				return
			}
			_, _ = w.Write([]byte(p.data))
			assert.NoError(t, w.Close())
		}
	}()

	for _, want := range []string{"baGVsbG8=", "4world"} {
		// b64 and j are not v4 parameters: both are ignored.
		resp, err := http.Get(httpSvr.URL + "?b64=1&j=0")
		require.NoError(t, err)
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())

		assert.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Equal(t, "text/plain; charset=UTF-8", resp.Header.Get("Content-Type"))
		assert.Equal(t, want, string(body))
	}
}

// serverPost sends one POST to conn and returns the recorded response.
func serverPost(conn *serverConn, contentType string, body io.Reader, length int64) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/?transport=polling", body)
	req.ContentLength = length
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	rec := httptest.NewRecorder()
	conn.ServeHTTP(rec, req)
	return rec
}

func TestServerPost(t *testing.T) {
	const text = "text/plain;charset=UTF-8"
	tests := []struct {
		name        string
		contentType string
		body        string
		chunked     bool
		status      int
		packets     []string // delivered to NextReader
	}{
		{"one packet", text, "4hi", false, http.StatusOK, []string{"hi"}},
		{"batch", text, "4a\x1e4b\x1e4c", false, http.StatusOK, []string{"a", "b", "c"}},
		{"base64 binary", text, "bAQID", false, http.StatusOK, []string{"\x01\x02\x03"}},
		{"exactly the limit", text, "4abcdefg", false, http.StatusOK, []string{"abcdefg"}},
		{"over the limit by length", text, "4abcdefgh", false, http.StatusRequestEntityTooLarge, nil},
		{"over the limit, chunked", text, "4abcdefgh", true, http.StatusRequestEntityTooLarge, nil},
		{"empty", text, "", false, http.StatusBadRequest, nil},
		{"empty record", text, "4a\x1e\x1e4b", false, http.StatusBadRequest, nil},
		{"v3 length prefix", text, "9:4abcd", false, http.StatusBadRequest, nil},
		{"octet-stream is v3 only", "application/octet-stream", "4a", false, http.StatusBadRequest, nil},
		{"octet-stream with a parameter", "application/octet-stream; charset=UTF-8", "4a", false, http.StatusBadRequest, nil},
		{"no charset, as python-engineio", "text/plain", "4a", false, http.StatusOK, []string{"a"}},
		{"no content type", "", "4a", false, http.StatusOK, []string{"a"}},
		{"another content type", "text/html", "4a", false, http.StatusOK, []string{"a"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			conn := newServerConn(&Transport{MaxPayload: 8}, httptest.NewRequest(http.MethodGet, "/", nil))
			defer func() { _ = conn.Close() }()
			require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))

			var got []string
			done := make(chan struct{})
			go func() {
				defer close(done)
				for range tc.packets {
					_, _, r, err := conn.NextReader()
					if !assert.NoError(t, err) {
						return
					}
					b, _ := io.ReadAll(r)
					got = append(got, string(b))
					assert.NoError(t, r.Close())
				}
			}()

			length := int64(len(tc.body))
			var body io.Reader = strings.NewReader(tc.body)
			if tc.chunked {
				length, body = -1, io.MultiReader(body) // hides the length from the handler
			}
			rec := serverPost(conn, tc.contentType, body, length)
			<-done

			assert.Equal(t, tc.status, rec.Code)
			assert.Equal(t, tc.packets, got)
			if tc.status == http.StatusOK {
				assert.Equal(t, "ok", rec.Body.String())
			}
		})
	}
}

// TestServerPostTooLargeKeepsSession: a 413 delivers nothing and does not end the
// session, while a malformed body does, as the batch it carried is lost.
func TestServerPostTooLargeKeepsSession(t *testing.T) {
	conn := newServerConn(&Transport{MaxPayload: 4}, httptest.NewRequest(http.MethodGet, "/", nil))
	defer func() { _ = conn.Close() }()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
	const text = "text/plain;charset=UTF-8"

	rec := serverPost(conn, text, strings.NewReader("4toolong"), -1)
	assert.Equal(t, http.StatusRequestEntityTooLarge, rec.Code)

	posted := make(chan *httptest.ResponseRecorder, 1)
	go func() { posted <- serverPost(conn, text, strings.NewReader("4ok"), 3) }()
	_, _, r, err := conn.NextReader()
	require.NoError(t, err)
	require.NoError(t, r.Close())
	assert.Equal(t, http.StatusOK, (<-posted).Code) // the client sends its next POST after this answer

	rec = serverPost(conn, text, strings.NewReader("9"), 1)
	assert.Equal(t, http.StatusBadRequest, rec.Code)
	_, _, _, err = conn.NextReader()
	require.ErrorIs(t, err, payload.ErrInvalidPayload)
}

func TestServerInvalidMethod(t *testing.T) {
	conn := newServerConn(Default, httptest.NewRequest(http.MethodGet, "/", nil))
	defer func() { _ = conn.Close() }()
	rec := httptest.NewRecorder()
	conn.ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/", nil))
	assert.Equal(t, http.StatusBadRequest, rec.Code)
}

// TestServerPostStalledBodyHitsReadDeadline: a POST that announces more bytes than it
// sends is cut by the session's read deadline, not held until the HTTP server times out.
func TestServerPostStalledBodyHitsReadDeadline(t *testing.T) {
	conn := newServerConn(Default, httptest.NewRequest(http.MethodGet, "/", nil))
	defer func() { _ = conn.Close() }()
	srv := httptest.NewServer(conn)
	defer srv.Close()
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(200*time.Millisecond)))

	c, err := net.Dial("tcp", srv.Listener.Addr().String())
	require.NoError(t, err)
	defer func() { _ = c.Close() }()
	_, err = io.WriteString(c, "POST /?transport=polling HTTP/1.1\r\nHost: x\r\nContent-Type: text/plain;charset=UTF-8\r\nContent-Length: 10\r\n\r\n4ab")
	require.NoError(t, err)

	require.NoError(t, c.SetReadDeadline(time.Now().Add(5*time.Second)))
	start := time.Now()
	resp, err := http.ReadResponse(bufio.NewReader(c), nil)
	require.NoError(t, err)
	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
	assert.Less(t, time.Since(start), 3*time.Second)
}

// endlessBody is the body of a request that never ends, and the ResponseWriter that sets the read
// deadline of it.
type endlessBody struct {
	http.ResponseWriter
	expired *time.Timer
}

func (b *endlessBody) SetReadDeadline(d time.Time) error {
	if d.IsZero() {
		b.expired.Stop()
	} else {
		b.expired.Reset(time.Until(d))
	}
	return nil
}

func (b *endlessBody) Read([]byte) (int, error) {
	<-b.expired.C
	return 0, os.ErrDeadlineExceeded
}

// TestServerPostBodyFollowsReadDeadline: the read of a body that is in progress ends at the read
// deadline that the connection then has, not at the one of its start, also when the connection has
// served a POST before.
func TestServerPostBodyFollowsReadDeadline(t *testing.T) {
	for _, tc := range []struct {
		name  string
		posts int           // before the one whose body does not end
		move  time.Duration // of the deadline, 100 ms after the start; the first one is at 200 ms
		want  time.Duration
	}{
		{"not moved", 0, 0, 200 * time.Millisecond},
		{"later", 0, 700 * time.Millisecond, 700 * time.Millisecond},
		{"not moved, after another POST", 1, 0, 200 * time.Millisecond},
		{"later, after two others", 2, 700 * time.Millisecond, 700 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				conn := handshakeConn()
				start := time.Now()
				require.NoError(t, conn.SetReadDeadline(start.Add(200*time.Millisecond)))
				for range tc.posts {
					go func() {
						if _, _, r, err := conn.NextReader(); err == nil {
							_ = r.Close()
						}
					}()
					r := pollRequest(http.MethodPost)
					r.Body = io.NopCloser(strings.NewReader("4a"))
					first := httptest.NewRecorder()
					conn.ServeHTTP(first, r)
					require.Equal(t, http.StatusOK, first.Code)
				}
				rec := httptest.NewRecorder()
				body := &endlessBody{ResponseWriter: rec, expired: time.NewTimer(time.Hour)}
				r := pollRequest(http.MethodPost)
				r.Body = io.NopCloser(body)
				served := make(chan struct{})
				go func() { defer close(served); conn.ServeHTTP(body, r) }()
				time.Sleep(100 * time.Millisecond)
				if tc.move > 0 {
					require.NoError(t, conn.SetReadDeadline(start.Add(tc.move)))
				}
				<-served
				require.InDelta(t, tc.want.Milliseconds(), time.Since(start).Milliseconds(), 40)
				require.Equal(t, http.StatusBadRequest, rec.Code)
			})
		})
	}
}

// deadlineWriter counts the read deadlines that are set on it.
type deadlineWriter struct {
	*httptest.ResponseRecorder
	set int
}

func (w *deadlineWriter) SetReadDeadline(time.Time) error { w.set++; return nil }

// TestServerPostTimerFiresLate: the timer of a body that fires, here by hand, when the body has been read
// or its request has ended leaves the ResponseWriter alone: net/http reads the connection again.
func TestServerPostTimerFiresLate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := handshakeConn()
		defer func() { _ = conn.Close() }()
		var bound *bodyBound // that of the connection, once the first POST has made it
		for range 2 {
			deadline := time.Now().Add(time.Hour)
			require.NoError(t, conn.SetReadDeadline(deadline))
			w := &deadlineWriter{ResponseRecorder: httptest.NewRecorder()}
			late := func() {
				t.Helper()
				require.False(t, bound.timer.Stop(), "the timer runs on")
				w.set = 0
				require.NoError(t, conn.SetReadDeadline(time.Now().Add(-time.Second)))
				bound.expire()
				require.Zero(t, w.set)
				require.NoError(t, conn.SetReadDeadline(deadline))
			}
			r := pollRequest(http.MethodPost)
			r.Body = io.NopCloser(strings.NewReader("4a"))
			served := make(chan struct{})
			go func() { defer close(served); conn.ServeHTTP(w, r) }()
			time.Sleep(10 * time.Millisecond) // the packet waits for the reader
			synctest.Wait()
			if bound != nil {
				late()
			}
			_, _, packet, err := conn.NextReader()
			require.NoError(t, err)
			require.NoError(t, packet.Close())
			<-served
			require.Equal(t, http.StatusOK, w.Code)
			bound = conn.body.Load()
			late()
		}
	})
}
