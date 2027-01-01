package client

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/gobwas/ws"
	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal/logtest"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/internal/eio"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

// closingHandler closes the client of conns in the record msg, as application code can.
type closingHandler struct {
	msg    string
	conns  chan engineio.Conn
	closed chan struct{}
}

func (closingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h closingHandler) Handle(_ context.Context, r slog.Record) error {
	if r.Message == h.msg {
		c := <-h.conns
		h.conns <- c
		_ = c.Close()
		close(h.closed)
	}
	return nil
}
func (h closingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h closingHandler) WithGroup(string) slog.Handler      { return h }

// patient is package polling with a minute in place of a second for the CLOSE packet, which has to
// leave however slow the machine is.
type patient struct{ transport.Transport }

func (p patient) Dial(u *url.URL, header http.Header) (transport.Conn, error) {
	conn, err := p.Transport.Dial(u, header)
	if err == nil {
		eio.SetCloseTimeout(conn, time.Minute)
	}
	return conn, err
}

// TestInstanceLoggerReentrant: a handler can close the polling client whose failed POST, of a
// message or of the CLOSE packet, it handles.
func TestInstanceLoggerReentrant(t *testing.T) {
	for _, tc := range []struct {
		msg string
		tr  transport.Transport
		end func(t *testing.T, c engineio.Conn)
	}{
		{"engineio: post request failed", polling.Default, func(t *testing.T, c engineio.Conn) {
			w, err := c.NextWriter(frame.String)
			require.NoError(t, err)
			_ = w.Close()
		}},
		{"engineio: send close packet failed", patient{polling.Default}, func(_ *testing.T, c engineio.Conn) { go func() { _ = c.Close() }() }},
	} {
		t.Run(tc.msg, func(t *testing.T) {
			opened := make(chan struct{}, 1)
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					panic(http.ErrAbortHandler) // the request fails
				}
				w.Header().Set("Content-Type", "text/plain; charset=UTF-8")
				select {
				case opened <- struct{}{}:
					_, _ = io.WriteString(w, `0{"sid":"x","upgrades":[],"pingInterval":25000,"pingTimeout":20000}`)
				default:
					<-r.Context().Done()
				}
			}))
			defer ts.Close()

			h := closingHandler{tc.msg, make(chan engineio.Conn, 1), make(chan struct{})}
			cl, err := (&Dialer{Logger: slog.New(h), Transports: []transport.Transport{tc.tr}}).Dial(ts.URL, nil)
			require.NoError(t, err)
			h.conns <- cl
			tc.end(t, cl)
			select {
			case <-h.closed:
			case <-time.After(10 * time.Second):
				ts.CloseClientConnections()
				t.Fatal("Close in the handler did not return")
			}
		})
	}
}

// TestInstanceLoggerOpenLost: a transport whose connection ends before the OPEN packet is a
// failed dial. The next transport connects, so only the WARN record tells it.
func TestInstanceLoggerOpenLost(t *testing.T) {
	srv := engineio.NewServer(nil)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("transport") != "websocket" {
			srv.ServeHTTP(w, r)
			return
		}
		if c, _, _, err := ws.UpgradeHTTP(r, w); err == nil {
			_ = c.Close()
		}
	}))
	defer ts.Close()
	defer func() { _ = srv.Close() }() // first: it ends the POST that waits for a reader

	rec := logtest.NewRecorder()
	d := Dialer{Logger: slog.New(rec), Transports: []transport.Transport{polling.Default, websocket.Default}}
	cl, err := d.Dial(ts.URL, nil)
	require.NoError(t, err)
	require.NoError(t, cl.Close())
	got := rec.Find("engineio: transport dial failed")
	require.Len(t, got, 1)
	require.Equal(t, "websocket", got[0]["transport"])
	require.Equal(t, slog.LevelWarn.String(), got[0]["level"])
	require.NotEmpty(t, got[0]["err"])
}

// TestInstanceLoggerLaterDefault: a client that was dialed without a logger writes to the
// slog.Default of the time of the record. Not parallel.
func TestInstanceLoggerLaterDefault(t *testing.T) {
	first, later := logtest.NewRecorder(), logtest.NewRecorder()
	logtest.SetDefault(t, first)
	c, err := (&Dialer{Transports: []transport.Transport{urlTransport{"01"}}}).Dial("http://host/", nil)
	require.NoError(t, err)
	slog.SetDefault(slog.New(later))
	_, _, err = c.NextReader()
	require.ErrorIs(t, err, io.EOF)
	const msg = "engineio: close connection failed"
	require.Len(t, later.Find(msg), 1)
	require.Empty(t, first.Find(msg))
}

// TestInstanceLoggerDisabledNoAlloc: the records of a failed dial and of a client cost no
// allocation while their level is off.
func TestInstanceLoggerDisabledNoAlloc(t *testing.T) {
	log := internal.ClientLogger(logger.Wrap(slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))))
	require.Zero(t, testing.AllocsPerRun(100, func() { dialFailed(log, false, "polling", errBroken) }))
	require.Zero(t, testing.AllocsPerRun(100, func() { log.Debug("engineio: close reader failed", "err", errBroken) }))
}
