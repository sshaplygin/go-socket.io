package engineio_test

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/client"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal/logtest"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// dialRaw opens a session on tr against url at the transport level: the connection
// neither answers PING nor sends anything the test does not write.
func dialRaw(t *testing.T, tr transport.Transport, rawURL string) transport.Conn {
	t.Helper()
	u, err := url.Parse(rawURL + "/?EIO=4")
	require.NoError(t, err)
	cl, err := tr.Dial(u, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cl.Close() })
	if o, ok := cl.(client.Opener); ok {
		_, err = o.Open()
	} else {
		var pt packet.Type
		var r io.ReadCloser
		_, pt, r, err = cl.NextReader()
		require.NoError(t, err)
		require.Equal(t, packet.OPEN, pt)
		err = r.Close()
	}
	require.NoError(t, err)
	return cl
}

// TestServerHeartbeat runs the Engine.IO v4 heartbeat over each transport: the server
// sends PING (`2`) PingInterval after the handshake and after each PONG, a client that
// answers with PONG (`3`) keeps the session open past several PingTimeouts, and the
// first unanswered PING closes it with reason "ping timeout" after PingTimeout.
func TestServerHeartbeat(t *testing.T) {
	// With the interval above the timeout, a PONG that left the ping timeout armed, or a
	// transport deadline of PingTimeout alone, would close the session before the next PING.
	heartbeats := map[string][2]time.Duration{
		"interval below timeout": {20 * time.Millisecond, 300 * time.Millisecond},
		"interval above timeout": {600 * time.Millisecond, 300 * time.Millisecond},
	}
	for _, tr := range []transport.Transport{polling.Default, websocket.Default} {
		for name, hb := range heartbeats {
			t.Run(tr.Name()+"/"+name, func(t *testing.T) { testServerHeartbeat(t, tr, hb[0], hb[1]) })
		}
	}
}

func testServerHeartbeat(t *testing.T, tr transport.Transport, interval, timeout time.Duration) {
	rec := logtest.NewRecorder()
	srv := engineio.NewServer(&engineio.Options{
		Logger: slog.New(rec), PingInterval: interval, PingTimeout: timeout,
	})
	t.Cleanup(func() { _ = srv.Close() })
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)

	cl := dialRaw(t, tr, ts.URL)
	conn, err := srv.Accept()
	require.NoError(t, err)
	go func() { _ = readAll(conn) }()

	start := time.Now()
	for i := 0; i < 3; i++ {
		require.NoError(t, cl.SetReadDeadline(time.Now().Add(5*time.Second)))
		ft, pt, r, err := cl.NextReader()
		require.NoError(t, err)
		data, err := io.ReadAll(r)
		require.NoError(t, err)
		require.NoError(t, r.Close())
		require.Equal(t, frame.String, ft)
		require.Equal(t, packet.PING, pt)
		require.Empty(t, data)

		w, err := cl.NextWriter(frame.String, packet.PONG)
		require.NoError(t, err)
		require.NoError(t, w.Close())
	}
	require.GreaterOrEqual(t, time.Since(start), 2*interval)
	require.Empty(t, rec.Find("engineio: session close"), "answered PINGs keep the session open")
	require.Equal(t, 1, srv.Count())

	require.NoError(t, cl.SetReadDeadline(time.Now().Add(5*time.Second)))
	_, pt, r, err := cl.NextReader()
	require.NoError(t, err)
	require.Equal(t, packet.PING, pt)
	require.NoError(t, r.Close())
	require.Eventually(t, func() bool { return len(rec.Find("engineio: session close")) == 1 },
		5*time.Second, time.Millisecond)
	require.Equal(t, "ping timeout", rec.Find("engineio: session close")[0]["reason"])
}

// TestPongInOverlappingPost: a client that answers a PING while the server still has its last POST
// loses that PONG. The session ends then, as on the Node server; it does not go on without a
// heartbeat until PingTimeout, here an hour. The message that was received before is delivered.
func TestPongInOverlappingPost(t *testing.T) {
	sent := make(chan struct{}, 1)
	f := newGuardFixture(t, &engineio.Options{PingInterval: 10 * time.Millisecond, PingTimeout: time.Hour,
		Hooks: &engineio.Hooks{PingSent: func(context.Context, engineio.SessionInfo) { sent <- struct{}{} }}})
	conn := f.openPolling(t)
	u := f.url + "/?EIO=4&transport=polling&sid=" + conn.ID()

	first := make(chan int, 1)
	go func() {
		status, _ := request(t, http.MethodPost, u, "4one\x1e4two", nil)
		first <- status
	}()
	_, r, err := conn.NextReader() // the POST is answered when "two" has been read
	require.NoError(t, err)
	require.NoError(t, r.Close())

	_, body := request(t, http.MethodGet, u, "", nil)
	require.Equal(t, "2", body)
	// The client can have the PING before its write returns, which fails when the session ends, and closes it.
	receive(t, sent, "end of the write of the PING")
	status, _ := request(t, http.MethodPost, u, "3", nil)
	require.Equal(t, http.StatusBadRequest, status)

	_, r, err = conn.NextReader()
	require.NoError(t, err)
	require.NoError(t, r.Close())
	require.Equal(t, http.StatusOK, <-first)
	last := make(chan error, 1)
	go func() {
		_, _, err := conn.NextReader()
		last <- err
	}()
	require.ErrorContains(t, receive(t, last, "end of the session"), "data request overlap from client")
	require.Equal(t, "transport error", conn.(engineio.Lifecycle).CloseReason())
}
