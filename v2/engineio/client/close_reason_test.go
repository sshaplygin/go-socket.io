package client

import (
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// stateServer opens a session on both transports. After the OPEN it runs then with the websocket
// connection, or answers each poll with poll and each POST with post.
func stateServer(t *testing.T, then func(net.Conn), poll, post http.HandlerFunc) *httptest.Server {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("transport") == "websocket" {
			c, _, _, err := ws.UpgradeHTTP(r, w)
			if err != nil {
				return
			}
			defer func() { _ = c.Close() }()
			_ = wsutil.WriteServerText(c, []byte(openPacket))
			then(c)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=UTF-8")
		switch {
		case q.Get("sid") == "":
			_, _ = io.WriteString(w, openPacket)
		case r.Method == http.MethodGet:
			poll(w, r)
		default:
			_, _ = io.Copy(io.Discard, r.Body)
			post(w, r)
		}
	}))
	t.Cleanup(ts.Close)
	return ts
}

// TestClientCloseReason: each cause gives its reason, on both transports. The first one stays.
func TestClientCloseReason(t *testing.T) {
	waiting := func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }
	answer := func(body string) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, body) }
	}
	gone := func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "gone", http.StatusBadRequest) }
	drain := func(c net.Conn) { _, _ = io.Copy(io.Discard, c) }
	dial := func(t *testing.T, tr transport.Transport, url string) *client {
		t.Helper()
		c, err := (&Dialer{Transports: []transport.Transport{tr}}).Dial(url, nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = c.Close() })
		state := c.(SessionState)
		require.Empty(t, state.CloseReason())
		return c.(*client)
	}
	pollingTransport, websocketTransport := &polling.Transport{Client: &http.Client{}}, &websocket.Transport{}

	for _, tc := range []struct {
		name string
		tr   transport.Transport
		then func(net.Conn)
		poll http.HandlerFunc
		want engineio.CloseReason
	}{
		{"CLOSE, polling", pollingTransport, nil, answer("1"), engineio.CloseTransportClose},
		{"CLOSE, websocket", websocketTransport, func(c net.Conn) { _ = wsutil.WriteServerText(c, []byte("1")); drain(c) }, nil, engineio.CloseTransportClose},
		{"close frame", websocketTransport, func(c net.Conn) { _ = ws.WriteFrame(c, ws.NewCloseFrame(nil)); drain(c) }, nil, engineio.CloseTransportClose},
		{"end of the TCP connection", websocketTransport, func(net.Conn) {}, nil, engineio.CloseTransportClose},
		{"refused poll", pollingTransport, nil, gone, engineio.CloseTransportError},
		{"unusable response", pollingTransport, nil, answer("9"), engineio.CloseTransportError},
		{"unusable message", websocketTransport, func(c net.Conn) { _ = wsutil.WriteServerText(c, []byte("9")); drain(c) }, nil, engineio.CloseTransportError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := dial(t, tc.tr, stateServer(t, tc.then, tc.poll, answer("ok")).URL)
			require.Error(t, readAll(c))
			require.Equal(t, string(tc.want), c.CloseReason())
			_ = c.Close()
			require.Equal(t, string(tc.want), c.CloseReason(), "after Close")
		})
	}

	for _, tr := range []transport.Transport{pollingTransport, websocketTransport} {
		t.Run("ping timeout, "+tr.Name(), func(t *testing.T) {
			c, err := (&Dialer{Transports: []transport.Transport{tr}}).Dial(silentServer(t, 20, 30).URL, nil)
			require.NoError(t, err)
			require.Equal(t, 30*time.Millisecond, c.(SessionState).PingTimeout())
			require.ErrorContains(t, readAll(c), "ping timeout")
			require.Equal(t, string(engineio.ClosePingTimeout), c.(SessionState).CloseReason())
		})
		t.Run("Close, "+tr.Name(), func(t *testing.T) {
			c := dial(t, tr, stateServer(t, drain, waiting, answer("ok")).URL)
			require.NoError(t, c.Close())
			require.Equal(t, string(engineio.CloseForced), c.CloseReason())
			require.Error(t, readAll(c))
			_, err := c.NextWriter(frame.String)
			if err == nil { // websocket fails when the message is complete
				w, _ := c.NextWriter(frame.String)
				err = w.Close()
			}
			require.Error(t, err)
			require.Equal(t, string(engineio.CloseForced), c.CloseReason())
		})
		t.Run("refused message, "+tr.Name(), func(t *testing.T) {
			c := dial(t, tr, stateServer(t, drain, waiting, answer("ok")).URL)
			w, err := c.NextWriter(frame.String)
			require.NoError(t, err)
			_, err = w.Write(make([]byte, 2<<20))
			if err == nil {
				err = w.Close()
			}
			require.Error(t, err)
			require.Empty(t, c.CloseReason(), "after %v", err)
			w, err = c.NextWriter(frame.String)
			require.NoError(t, err)
			require.NoError(t, w.Close())
			require.Empty(t, c.CloseReason())
		})
	}

	// A write that fails before the reader has met the end.
	t.Run("failed POST", func(t *testing.T) {
		c := dial(t, pollingTransport, stateServer(t, nil, waiting, gone).URL)
		w, err := c.NextWriter(frame.String)
		require.NoError(t, err)
		_ = w.Close() // it can return before the answer
		require.Eventually(t, c.failed, bound, time.Millisecond)
		_, err = c.NextWriter(frame.String)
		require.Error(t, err)
		require.Equal(t, string(engineio.CloseTransportError), c.CloseReason())
	})
	for name, tc := range map[string]struct {
		peer bool
		want engineio.CloseReason
	}{
		"failed write":                           {false, engineio.CloseTransportError},
		"failed write after the end of the peer": {true, engineio.CloseTransportClose},
	} {
		t.Run(name, func(t *testing.T) {
			c := &client{conn: failedConn{peer: tc.peer}, log: slog.New(slog.DiscardHandler)}
			w, err := c.NextWriter(frame.String)
			require.NoError(t, err)
			require.ErrorIs(t, w.Close(), errBroken)
			require.Equal(t, string(tc.want), c.CloseReason())
		})
	}

	// Nobody has met the end of the connection when Close is called.
	t.Run("Close after a failure", func(t *testing.T) {
		c := dial(t, pollingTransport, stateServer(t, nil, gone, answer("ok")).URL)
		require.Eventually(t, c.failed, bound, time.Millisecond)
		require.Empty(t, c.CloseReason())
		_ = c.Close()
		require.Equal(t, string(engineio.CloseTransportError), c.CloseReason())
	})
}

// failedConn is a connection whose writes fail. peer tells that its peer has ended it.
type failedConn struct {
	transport.Conn
	peer bool
}

func (f failedConn) PeerClosed() bool { return f.peer }
func (f failedConn) NextWriter(frame.Type, packet.Type) (io.WriteCloser, error) {
	return brokenWriter{}, nil
}

type brokenWriter struct{}

func (brokenWriter) Write([]byte) (int, error) { return 0, errBroken }
func (brokenWriter) Close() error              { return errBroken }
