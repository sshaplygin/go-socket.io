package engineio_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/client"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// TestServerCloseClosesUnacceptedSessions checks that Close closes and
// removes the sessions nobody accepted: one in the hand-off buffer, one whose
// sender waits, and one whose handshake completes after Close. It checks them
// before calling Accept, which would also drop a session it receives after
// Close.
//
// Covers 1I-T11 (S).
func TestServerCloseClosesUnacceptedSessions(t *testing.T) {
	closing, closed := make(chan struct{}), make(chan struct{})
	svr := engineio.NewServer(&engineio.Options{RequestChecker: func(r *http.Request) (http.Header, error) {
		if r.Header.Get("X-Late") != "" { // the handshake has begun
			close(closing)
			<-closed
		}
		return nil, nil
	}})
	httpSvr := httptest.NewServer(svr)
	defer httpSvr.Close()

	header := http.Header{}
	dial := func() engineio.Conn {
		d := client.Dialer{Transports: []transport.Transport{websocket.Default}}
		c, err := d.Dial(httpSvr.URL, header)
		require.NoError(t, err)
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	clients := []engineio.Conn{dial(), dial()}
	require.Eventually(t, func() bool { return engineio.ConnChanLen(svr) == 1 }, time.Second, time.Millisecond,
		"a session in the hand-off buffer")
	closes := make(chan error, 1)
	go func() {
		<-closing
		closes <- svr.Close()
		close(closed)
	}()
	header.Set("X-Late", "yes")
	clients = append(clients, dial())
	require.NoError(t, <-closes)

	deadline := time.After(time.Second)
	errs := make(chan error, len(clients))
	for _, c := range clients {
		go func(c engineio.Conn) { _, _, err := c.NextReader(); errs <- err }(c)
	}
	for range clients {
		select {
		case err := <-errs:
			require.Error(t, err)
		case <-deadline:
			t.Fatal("a client of an unaccepted session can still read")
		}
	}
	for svr.Count() != 0 {
		select {
		case <-deadline:
			t.Fatalf("%d unaccepted sessions still registered", svr.Count())
		case <-time.After(5 * time.Millisecond):
		}
	}

	_, err := svr.Accept()
	require.ErrorIs(t, err, io.EOF)
}

// TestClosedServerRefusesHandshake: a closed server answers a handshake with 503 and reports it
// as any other rejected one. It serves a preflight.
func TestClosedServerRefusesHandshake(t *testing.T) {
	var log hookLog
	svr := engineio.NewServer(&engineio.Options{Hooks: log.hooks()})
	require.NoError(t, svr.Close())
	for method, status := range map[string]int{http.MethodGet: http.StatusServiceUnavailable, http.MethodOptions: http.StatusOK} {
		w := httptest.NewRecorder()
		svr.ServeHTTP(w, httptest.NewRequest(method, "/?EIO=4&transport=polling", nil))
		require.Equal(t, status, w.Code, method)
	}
	require.Len(t, log.find("HandshakeStart"), 1)
	require.Equal(t, engineio.RejectServerClosed, log.find("RequestRejected")[0].result)
	ends := log.find("HandshakeEnd")
	require.Len(t, ends, 1)
	require.Equal(t, engineio.HandshakeResultClosed, ends[0].result)
}
