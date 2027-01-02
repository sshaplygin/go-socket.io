package polling

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
)

const unknownSID = `{"code":1,"message":"Session ID unknown"}`

// TestServerWaitingPollAtEnd: the poll that waits when the session ends is answered with
// one last packet, as on the Node server: NOOP when the client sent CLOSE, CLOSE otherwise.
// Later requests are answered as for an unknown sid.
func TestServerWaitingPollAtEnd(t *testing.T) {
	post := func(conn *serverConn, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, "/?transport=polling&EIO=4&sid=abc", strings.NewReader(body))
		r.Header.Set("Content-Type", contentType)
		w := httptest.NewRecorder()
		conn.ServeHTTP(w, r)
		return w
	}
	get := func(conn *serverConn) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		conn.ServeHTTP(w, pollRequest(http.MethodGet))
		return w
	}
	for _, tc := range []struct {
		name, last, failure string // the last packet and the error of the accepted writer
		end                 func(t *testing.T, conn *serverConn)
	}{
		{"closed by the server", "1", "EOF", func(t *testing.T, conn *serverConn) {
			require.NoError(t, conn.Close())
		}},
		{"closed by the client", "6", "EOF", func(t *testing.T, conn *serverConn) {
			read := make(chan error, 1)
			go func() { // the session closes the connection when it reads CLOSE
				_, pt, r, err := conn.NextReader()
				if err == nil {
					assert.Equal(t, packet.CLOSE, pt)
					_ = r.Close()
					err = conn.Close()
				}
				read <- err
			}()
			w := post(conn, "1")
			assert.Equal(t, http.StatusOK, w.Code, w.Body)
			select {
			case err := <-read:
				require.NoError(t, err)
			case <-time.After(5 * time.Second):
				t.Fatal("CLOSE was not read")
			}
		}},
		{"malformed POST", "1", "read: ", func(t *testing.T, conn *serverConn) {
			assert.Equal(t, http.StatusBadRequest, post(conn, "abc").Code)
		}},
		{"overlapping poll", "1", "overlap from client", func(t *testing.T, conn *serverConn) {
			w := get(conn)
			assert.Equal(t, http.StatusBadRequest, w.Code)
			assert.JSONEq(t, `{"code":3,"message":"Bad request"}`, w.Body.String())
			require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
			_, _, _, err := conn.NextReader()
			require.ErrorContains(t, err, "overlap from client", "the session ends")
		}},
		{"overlapping POST", "1", "data request overlap from client", func(t *testing.T, conn *serverConn) {
			first := make(chan *httptest.ResponseRecorder, 1)
			go func() { first <- post(conn, "4a\x1e4b") }()
			_, _, r, err := conn.NextReader() // the first POST lasts until "b" is read
			require.NoError(t, err)
			require.NoError(t, r.Close())
			w := post(conn, "3")
			assert.Equal(t, http.StatusBadRequest, w.Code)
			assert.JSONEq(t, `{"code":3,"message":"Bad request"}`, w.Body.String())
			_, _, r, err = conn.NextReader()
			require.NoError(t, err, "a POST received in full is delivered")
			require.NoError(t, r.Close())
			assert.Equal(t, http.StatusOK, (<-first).Code)
			_, _, _, err = conn.NextReader()
			require.ErrorContains(t, err, "data request overlap from client", "the session ends")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := handshakeConn()
			t.Cleanup(func() { _ = conn.Close() })
			waiting := make(chan *httptest.ResponseRecorder, 1)
			go func() { waiting <- get(conn) }()
			w, err := conn.NextWriter(frame.String, packet.MESSAGE) // returns once that poll waits
			require.NoError(t, err)

			tc.end(t, conn)
			select {
			case w := <-waiting:
				assert.Equal(t, http.StatusOK, w.Code)
				assert.Equal(t, tc.last, w.Body.String())
			case <-time.After(5 * time.Second):
				t.Fatal("the waiting poll was not answered")
			}
			require.ErrorContains(t, w.Close(), tc.failure, "the packet is not sent")
			for _, w := range []*httptest.ResponseRecorder{get(conn), post(conn, "4a")} {
				assert.Equal(t, http.StatusBadRequest, w.Code)
				assert.JSONEq(t, unknownSID, w.Body.String())
			}
		})
	}
}

// TestServerCancelledPoll: a client that drops its waiting poll ends the session, as on the
// Node server. Before, the poll kept waiting: it took the next packet, which was lost, and
// every later poll was refused as overlapping.
func TestServerCancelledPoll(t *testing.T) {
	conn := handshakeConn()
	srv := httptest.NewServer(conn)
	t.Cleanup(srv.Close)
	t.Cleanup(func() { _ = conn.Close() }) // first: srv.Close waits for a poll it holds

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	require.NoError(t, err)
	polled := make(chan struct{})
	go func() {
		defer close(polled)
		if resp, err := http.DefaultClient.Do(req); err == nil {
			_ = resp.Body.Close()
		}
	}()
	w, err := conn.NextWriter(frame.String, packet.MESSAGE) // returns once the poll waits
	require.NoError(t, err)
	cancel()
	<-polled

	require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
	_, _, _, err = conn.NextReader()
	require.ErrorContains(t, err, "poll connection closed prematurely")
	require.ErrorContains(t, w.Close(), "poll connection closed prematurely")

	resp, err := http.Get(srv.URL)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

// TestServerOpeningRequestRefused: the request that opens a session is an error for the client when its
// answer cannot have the OPEN packet. The connection reports that only when an upgrade is the cause,
// which an open session alone can have: the server reports a session that has failed to open.
func TestServerOpeningRequestRefused(t *testing.T) {
	for _, tc := range []struct {
		name          string
		before, while func(c *serverConn, endRequest func()) // called before the request, or while it waits
		reasons       []string
	}{
		{name: "paused", before: func(c *serverConn, _ func()) { c.Pause() }, reasons: []string{"bad upgrade"}},
		{name: "paused while it waits", while: func(c *serverConn, _ func()) { c.Pause() }, reasons: []string{"bad upgrade"}},
		{name: "replaced and closed", before: func(c *serverConn, _ func()) { c.Pause(); c.SetReplaced(); _ = c.Close() },
			reasons: []string{"bad upgrade"}},
		{name: "closed", before: func(c *serverConn, _ func()) { _ = c.Close() }},
		{name: "closed while it waits", while: func(c *serverConn, _ func()) { _ = c.Close() }},
		{name: "the request ends while it waits", while: func(_ *serverConn, endRequest func()) { endRequest() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var got rejections
				conn := got.of(t, handshakeConn())
				defer func() { _ = conn.Close() }()
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				r := pollRequest(http.MethodGet).WithContext(ctx)
				internal.SetHandshake(conn, r)
				if tc.before != nil {
					tc.before(conn, cancel)
				}
				w, done := httptest.NewRecorder(), make(chan struct{})
				go func() { defer close(done); conn.ServeHTTP(w, r) }()
				synctest.Wait()
				if tc.while != nil {
					tc.while(conn, cancel)
				}
				<-done
				require.Equal(t, http.StatusBadRequest, w.Code)
				require.JSONEq(t, `{"code":3,"message":"Bad request"}`, w.Body.String())
				require.Equal(t, tc.reasons, got.reasons)
			})
		})
	}
}
