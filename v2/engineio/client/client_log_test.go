package client

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal/logtest"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

// readAll reads conn until NextReader fails; the session then has closed itself.
func readAll(conn engineio.Conn) error {
	for {
		_, r, err := conn.NextReader()
		if err != nil {
			return err
		}
		_, _ = io.Copy(io.Discard, r)
		_ = r.Close()
	}
}

// TestDialFailureRecords dials through two failing polling transports and an invalid URL
// with a recording logger. The failure Dial does not return is one WARN; the errors
// it returns and the polling client's request failures, which reach its reader, are
// DEBUG; every message follows the 1.L pattern.
func TestDialFailureRecords(t *testing.T) {
	rec := logtest.NewRecorder()

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "down", http.StatusInternalServerError)
	}))
	defer ts.Close()
	d := Dialer{Logger: slog.New(rec), Transports: []transport.Transport{polling.Default, polling.Default}}
	_, err := d.Dial(ts.URL, nil)
	require.Error(t, err)
	_, err = d.Dial("http://[::1", nil)
	require.Error(t, err)

	pattern := regexp.MustCompile(`^(engineio|socketio|logger): [a-z][a-z0-9 ]*$`)
	var loud []map[string]string
	for _, m := range rec.Find("") {
		assert.Regexp(t, pattern, m["msg"])
		if m["level"] != slog.LevelDebug.String() {
			loud = append(loud, m)
		}
	}
	require.Len(t, loud, 1)
	assert.Equal(t, "engineio: transport dial failed", loud[0]["msg"])
	assert.Equal(t, slog.LevelWarn.String(), loud[0]["level"])
	assert.Equal(t, "polling", loud[0]["transport"])
	assert.Len(t, rec.Find("engineio: transport dial failed"), 2)
	assert.Len(t, rec.Find("engineio: parse url failed"), 1)
}

// TestClientPeerCloseRecords closes the accepted session of a Dialer client
// that does not close itself, or has a websocket peer send a close frame after OPEN,
// and reads the client until NextReader fails, with a recording logger: the
// failure reaches the reader, so the 1.L Levels rule allows no record above DEBUG.
//
// Covers the 1.L Levels rule on the engine.io client (P, W); no 1L-T case.
func TestClientPeerCloseRecords(t *testing.T) {
	for _, tr := range []transport.Transport{polling.Default, websocket.Default} {
		t.Run(tr.Name(), func(t *testing.T) {
			rec := logtest.NewRecorder()
			srv := engineio.NewServer(&engineio.Options{Logger: slog.New(rec), PingInterval: 50 * time.Millisecond, Transports: []transport.Transport{tr}})
			defer func() { _ = srv.Close() }()
			ts := httptest.NewServer(srv)
			defer ts.Close()

			cl, err := (&Dialer{Logger: slog.New(rec), Transports: []transport.Transport{tr}}).Dial(ts.URL, nil)
			require.NoError(t, err)
			defer func() { _ = cl.Close() }()
			conn, err := srv.Accept()
			require.NoError(t, err)
			require.NoError(t, conn.Close())
			require.Error(t, readAll(cl))
			for _, m := range rec.Find("") {
				assert.Contains(t, []string{slog.LevelDebug.String(), logger.LevelTrace.String()}, m["level"], "%v", m)
			}
		})
	}
	t.Run("websocket close frame", func(t *testing.T) {
		rec := logtest.NewRecorder()
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			c, _, _, err := ws.UpgradeHTTP(r, w)
			if err != nil {
				return
			}
			defer func() { _ = c.Close() }()
			open := `0{"sid":"x","upgrades":[],"pingInterval":50,"pingTimeout":5000}`
			_ = wsutil.WriteServerText(c, []byte(open))
			_ = ws.WriteFrame(c, ws.NewCloseFrame(ws.NewCloseFrameBody(ws.StatusNormalClosure, "")))
			_, _ = io.Copy(io.Discard, c)
		}))
		defer ts.Close()

		cl, err := (&Dialer{Logger: slog.New(rec), Transports: []transport.Transport{websocket.Default}}).Dial(ts.URL, nil)
		require.NoError(t, err)
		defer func() { _ = cl.Close() }()
		require.Error(t, readAll(cl))
		for _, m := range rec.Find("") {
			assert.Equal(t, slog.LevelDebug.String(), m["level"], "%v", m)
		}
	})
}

// brokenConn is a transport.Conn whose first reader is a packet of type first (PONG
// by default) that fails to close with errBroken, the failure its next NextReader
// returns, as transports keep read failures. Its NextWriter records the packet type
// and fails with errBroken.
type brokenConn struct {
	transport.Conn
	first packet.Type
	reads int
	wrote []packet.Type
	close int // calls of Close
}

var errBroken = errors.New("broken")

type brokenReader struct{ io.Reader }

func (brokenReader) Close() error { return errBroken }

func (c *brokenConn) NextReader() (frame.Type, packet.Type, io.ReadCloser, error) {
	if c.reads++; c.reads == 1 {
		if c.first == 0 {
			c.first = packet.PONG
		}
		return frame.String, c.first, brokenReader{strings.NewReader("")}, nil
	}
	return 0, 0, nil, errBroken
}

func (c *brokenConn) SetReadDeadline(time.Time) error { return nil }

func (c *brokenConn) NextWriter(_ frame.Type, pt packet.Type) (io.WriteCloser, error) {
	c.wrote = append(c.wrote, pt)
	return nil, errBroken
}

func (c *brokenConn) Close() error { c.close++; return nil }

// deadlineRecorder is a transport and its own connection: it answers with OPEN and records
// the read deadlines Dial sets, failing each with err. Dial calls no method of the nil
// embedded interfaces.
type deadlineRecorder struct {
	transport.Transport
	transport.Conn
	set []time.Time
	err error
}

func (r *deadlineRecorder) Name() string                                       { return "recorder" }
func (r *deadlineRecorder) Dial(*url.URL, http.Header) (transport.Conn, error) { return r, nil }
func (r *deadlineRecorder) SetReadDeadline(d time.Time) error                  { r.set = append(r.set, d); return r.err }
func (r *deadlineRecorder) Close() error                                       { return nil }

func (r *deadlineRecorder) NextReader() (frame.Type, packet.Type, io.ReadCloser, error) {
	return frame.String, packet.OPEN, io.NopCloser(strings.NewReader(`{"sid":"s"}`)), nil
}

// TestClientPongFailure: the client answers a server PING with PONG from NextReader;
// when the PONG cannot be written, the client closes (its connection is closed and its
// heartbeat timer stopped) and NextReader returns that failure, as later calls do, so
// nothing is logged above DEBUG. Not parallel: it sets slog.Default.
//
// Covers the 1.L Levels rule on the engine.io client; no 1L-T case.
func TestClientPongFailure(t *testing.T) {
	rec := logtest.NewRecorder()
	logtest.SetDefault(t, rec)
	conn := &brokenConn{first: packet.PING}
	cl := &client{conn: conn, log: logger.Log, params: transport.ConnParameters{PingInterval: time.Hour}}
	cl.startHeartbeat()
	_, _, err := cl.NextReader()
	require.ErrorIs(t, err, errBroken)
	require.Equal(t, []packet.Type{packet.PONG}, conn.wrote)
	require.Equal(t, 1, conn.close, "a failed PONG closes the client")
	require.False(t, cl.pingTimer.Stop(), "the heartbeat timer was stopped")
	_, _, err = cl.NextReader()
	require.ErrorIs(t, err, errBroken)
	for _, m := range rec.Find("") {
		assert.Equal(t, slog.LevelDebug.String(), m["level"], "%v", m)
	}
}

// TestClientReaderCloseRecord: a failing reader Close in the engine.io client's
// NextReader, whose failure NextReader then returns, logs nothing above DEBUG under the
// 1.L Levels rule. Not parallel: it sets slog.Default.
//
// Covers the 1.L Levels rule on the engine.io client; no 1L-T case.
func TestClientReaderCloseRecord(t *testing.T) {
	rec := logtest.NewRecorder()
	logtest.SetDefault(t, rec)
	_, _, err := (&client{conn: &brokenConn{}, log: logger.Log}).NextReader()
	require.ErrorIs(t, err, errBroken)
	require.Len(t, rec.Find("engineio: close reader failed"), 1)
	for _, m := range rec.Find("") {
		assert.Equal(t, slog.LevelDebug.String(), m["level"], "%v", m)
	}
}
