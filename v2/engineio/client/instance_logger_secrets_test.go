package client

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal/logtest"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
)

// noSecret fails the test when a record of rec contains one of secrets.
func noSecret(t *testing.T, rec *logtest.Recorder, secrets ...string) {
	t.Helper()
	for _, m := range rec.Find("") {
		for _, secret := range secrets {
			require.NotContains(t, fmt.Sprint(m), secret)
		}
	}
}

// TestInstanceLoggerStoredError: a POST that fails while the application reads a message ends the
// connection. After Close it returns that error from the Close of the readers of the packets that
// follow, PING and NOOP. The records of these have no part of the URL that is a secret.
func TestInstanceLoggerStoredError(t *testing.T) {
	for _, pt := range []packet.Type{packet.PING, packet.NOOP} {
		t.Run(pt.String(), func(t *testing.T) {
			var gets atomic.Int32
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					panic(http.ErrAbortHandler) // the request fails
				}
				w.Header().Set("Content-Type", "text/plain; charset=UTF-8")
				switch gets.Add(1) {
				case 1:
					_, _ = io.WriteString(w, `0{"sid":"s3ssion","upgrades":[],"pingInterval":25000,"pingTimeout":20000}`)
				case 2:
					_, _ = io.WriteString(w, "4hi\x1e"+string(pt.StringByte()))
				default:
					<-r.Context().Done()
				}
			}))
			defer ts.Close()

			rec := logtest.NewRecorder()
			d := Dialer{Logger: slog.New(rec), Transports: []transport.Transport{&polling.Transport{Client: &http.Client{}}}}
			c, err := d.Dial(strings.Replace(ts.URL, "//", "//user:passw0rd@", 1)+"/?token=t0ken", nil)
			require.NoError(t, err)
			defer func() { _ = c.Close() }()
			_, r, err := c.NextReader()
			require.NoError(t, err)
			w, err := c.NextWriter(frame.String)
			require.NoError(t, err)
			require.NoError(t, w.Close())
			rec.Wait(t, "engineio: post request failed")
			require.NoError(t, c.Close())
			_ = r.Close()
			_, _, err = c.NextReader()
			require.ErrorContains(t, err, "t0ken", "the caller gets the whole error")

			require.Contains(t, rec.Wait(t, "engineio: close reader failed")[0]["err"], "Post")
			noSecret(t, rec, "s3ssion", "passw0rd", "t0ken")
		})
	}
}

// urlTransport is a transport of an application whose connections end with an error that
// quotes a URL.
type urlTransport struct{ packets string }

func (urlTransport) Name() string { return "url" }
func (urlTransport) Accept(http.ResponseWriter, *http.Request) (transport.Conn, error) {
	return nil, errors.ErrUnsupported
}
func (u urlTransport) Dial(*url.URL, http.Header) (transport.Conn, error) {
	return &urlConn{packets: u.packets, closed: make(chan struct{}, 8)}, nil
}

// urlConn reads the packets, one byte each and OPEN with parameters, and fails to write.
type urlConn struct {
	transport.Conn
	packets string
	closed  chan struct{}
}

var errURL = &url.Error{Op: "Post", URL: "http://user:passw0rd@host/?sid=s3ssion&token=t0ken", Err: io.ErrUnexpectedEOF}

func (*urlConn) SetReadDeadline(time.Time) error { return nil }
func (c *urlConn) Close() error                  { c.closed <- struct{}{}; return errURL }
func (*urlConn) NextWriter(frame.Type, packet.Type) (io.WriteCloser, error) {
	return nil, errURL
}
func (c *urlConn) NextReader() (frame.Type, packet.Type, io.ReadCloser, error) {
	if c.packets == "" {
		<-c.closed
		return 0, 0, nil, errURL
	}
	pt := packet.ByteToPacketType(c.packets[0], frame.String)
	c.packets = c.packets[1:]
	return frame.String, pt, urlReader{strings.NewReader(`{"sid":"x","upgrades":[],"pingInterval":100,"pingTimeout":100}`)}, nil
}

type urlReader struct{ io.Reader }

func (urlReader) Close() error { return errURL }

// TestInstanceLoggerTransportError: every record of a dial and its client that has an error of
// the connection, returned by its Close or by the Close of a reader, goes to the logger of the
// dialer, not to slog.Default, and leaves the URL's secrets out. 0 is OPEN, 1 CLOSE, 2 PING,
// 6 NOOP. Not parallel: it sets slog.Default.
func TestInstanceLoggerTransportError(t *testing.T) {
	const reader, conn = "engineio: close reader failed", "engineio: close connection failed"
	for _, tc := range []struct {
		name          string
		transports    []transport.Transport
		readers, ends int // the records of Close of a reader and of a connection
	}{
		{"failed attempts", []transport.Transport{urlTransport{"6"}, urlTransport{"6"}}, 2, 2},
		{"CLOSE", []transport.Transport{urlTransport{"01"}}, 1, 1},
		{"PING", []transport.Transport{urlTransport{"02"}}, 2, 1},
		{"NOOP, ping timeout", []transport.Transport{urlTransport{"06"}}, 2, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec, global := logtest.NewRecorder(), logtest.NewRecorder()
			logtest.SetDefault(t, global)
			c, err := (&Dialer{Logger: slog.New(rec), Transports: tc.transports}).Dial("http://host/", nil)
			if err == nil {
				_, _, err = c.NextReader()
			}
			require.Error(t, err)
			rec.Wait(t, conn) // the timer writes it
			require.Len(t, rec.Find(reader), tc.readers)
			require.Len(t, rec.Find(conn), tc.ends)
			for _, m := range append(rec.Find(reader), rec.Find(conn)...) {
				require.Equal(t, `Post "http://host/": unexpected EOF`, m["err"])
			}
			for _, m := range global.Find("") { // another test can have left a client
				require.NotContains(t, m["err"], "http://host/")
			}
			noSecret(t, rec, "s3ssion", "passw0rd", "t0ken")
		})
	}
}
