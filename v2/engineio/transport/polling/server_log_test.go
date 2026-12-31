package polling

import (
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
)

func pollRequest(method string) *http.Request {
	r := httptest.NewRequest(method, "/?transport=polling&EIO=4&sid=abc", nil)
	r.RemoteAddr = "192.0.2.1:4000"
	return r
}

// handshakeConn returns a connection created as Transport.Accept creates it: from the
// handshake request, which carries no sid.
func handshakeConn() *serverConn {
	return newServerConn(Default, httptest.NewRequest(http.MethodGet, "/?transport=polling&EIO=4", nil))
}

// rejections keeps the reasons of the requests that a connection answers with an error, as it
// tells them to its server.
type rejections struct {
	mu      sync.Mutex
	reasons []string
}

func (l *rejections) of(t *testing.T, c *serverConn) *serverConn {
	internal.SetRejected(c, func(r *http.Request, reason string, err error) {
		l.mu.Lock()
		defer l.mu.Unlock()
		assert.Equal(t, "abc", r.URL.Query().Get("sid"))
		assert.Equal(t, reason == "flush" || reason == "flush again", err != nil)
		l.reasons = append(l.reasons, reason)
	})
	return c
}

// TestServerBadMethod checks the invalid-method answer: HTTP 400 with the Engine.IO
// error body code 3, and the one rejection.
func TestServerBadMethod(t *testing.T) {
	var got rejections
	conn := got.of(t, handshakeConn())
	w := httptest.NewRecorder()
	conn.ServeHTTP(w, pollRequest(http.MethodPut))

	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.JSONEq(t, `{"code":3,"message":"Bad request"}`, w.Body.String())
	assert.Equal(t, "application/json", w.Header().Get("Content-Type"))

	require.Equal(t, []string{"bad method"}, got.reasons)
}

// TestServerFlushReasons checks the reason of a failed poll: "flush" for an overlapping poll and
// for the first report of a passed write deadline, "flush again" for its repeats, and "unknown
// sid" once the connection has ended.
func TestServerFlushReasons(t *testing.T) {
	poll := func(conn *serverConn, status int) {
		w := httptest.NewRecorder()
		conn.ServeHTTP(w, pollRequest(http.MethodGet))
		assert.Equal(t, status, w.Code)
	}
	const failed, refused = http.StatusInternalServerError, http.StatusBadRequest
	expired := func(conn *serverConn) {
		require.NoError(t, conn.SetWriteDeadline(time.Now().Add(-time.Second)))
	}
	t.Run("failure then repeat", func(t *testing.T) {
		var got rejections
		conn := got.of(t, handshakeConn())
		expired(conn)
		poll(conn, failed)
		poll(conn, failed)
		assert.Equal(t, []string{"flush", "flush again"}, got.reasons)
	})

	t.Run("closed", func(t *testing.T) {
		var got rejections
		conn := got.of(t, handshakeConn())
		require.NoError(t, conn.Close())
		poll(conn, refused)
		assert.Equal(t, []string{"unknown sid"}, got.reasons)
	})

	t.Run("failed then closed", func(t *testing.T) {
		var got rejections
		conn := got.of(t, handshakeConn())
		expired(conn)
		poll(conn, failed)
		require.NoError(t, conn.Close())
		poll(conn, refused)
		assert.Equal(t, []string{"flush", "unknown sid"}, got.reasons)
	})

	t.Run("failure of an accepted packet", func(t *testing.T) {
		var got rejections
		conn := got.of(t, handshakeConn())
		done := make(chan struct{})
		go func() { defer close(done); poll(conn, failed) }()
		w, err := conn.NextWriter(frame.String, packet.MESSAGE) // returns once that poll waits
		require.NoError(t, err)
		expired(conn)
		require.ErrorIs(t, w.Close(), os.ErrDeadlineExceeded)
		<-done
		assert.Equal(t, []string{"flush"}, got.reasons)
	})

	// The overlap ends the connection; the waiting poll gets its last packet and no record.
	t.Run("overlap", func(t *testing.T) {
		var got rejections
		conn := got.of(t, handshakeConn())
		done := make(chan struct{})
		go func() { defer close(done); conn.ServeHTTP(httptest.NewRecorder(), pollRequest(http.MethodGet)) }()
		w, err := conn.NextWriter(frame.String, packet.MESSAGE) // returns once that poll waits
		require.NoError(t, err)
		poll(conn, refused)
		require.ErrorContains(t, w.Close(), "overlap from client")
		<-done
		poll(conn, refused)
		assert.Equal(t, []string{"flush", "unknown sid"}, got.reasons)
	})

	t.Run("read failure then closed", func(t *testing.T) {
		var got rejections
		conn := got.of(t, handshakeConn())
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(-time.Second)))
		require.Error(t, conn.FeedIn(strings.NewReader("4hello")))
		require.NoError(t, conn.Close())
		poll(conn, refused)
		assert.Equal(t, []string{"unknown sid"}, got.reasons)
	})
}
