package engineio_test

import (
	"bufio"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/client"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal/logtest"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
)

// TestInstanceLoggerBounded: text of a peer in a record is at most 1024 bytes long: the
// transport of a request, and what a server answers a client, an OPEN packet that does not
// decode and a status line.
func TestInstanceLoggerBounded(t *testing.T) {
	long := strings.Repeat("7", 300_000)
	for _, tc := range []struct {
		name, msg, key, want string
		run                  func(t *testing.T, log *slog.Logger)
	}{
		{"transport", "engineio: request rejected", "transport", "777", func(_ *testing.T, log *slog.Logger) {
			srv := engineio.NewServer(&engineio.Options{Logger: log})
			srv.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/?EIO=4&transport="+long, nil))
		}},
		{"OPEN packet", "engineio: transport dial failed", "err", "cannot unmarshal number", func(t *testing.T, log *slog.Logger) {
			dialAnswer(t, log, "HTTP/1.1 200 OK\r\nContent-Type: text/plain; charset=UTF-8\r\nConnection: close\r\n\r\n"+
				`0{"sid":"x","pingInterval":`+long+`}`)
		}},
		{"status line", "engineio: transport dial failed", "err", "invalid request: 500", func(t *testing.T, log *slog.Logger) {
			dialAnswer(t, log, "HTTP/1.1 500 "+long+"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := logtest.NewRecorder()
			tc.run(t, slog.New(rec))
			require.Contains(t, rec.Wait(t, tc.msg)[0][tc.key], tc.want)
			for _, m := range rec.Find("") {
				for key, value := range m {
					require.LessOrEqual(t, len(value), 1024, "%s of %q", key, m["msg"])
				}
			}
		})
	}
}

// dialAnswer dials a server that answers with the bytes of answer.
func dialAnswer(t *testing.T, log *slog.Logger, answer string) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		c, rw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer func() { _ = c.Close() }()
		out := bufio.NewWriter(rw)
		_, _ = io.WriteString(out, answer)
		_ = out.Flush()
		_ = rw.Flush()
	}))
	defer ts.Close()
	_, err := (&client.Dialer{Logger: log, Transports: []transport.Transport{polling.Default}}).Dial(ts.URL, nil)
	require.Error(t, err)
	require.Greater(t, len(err.Error()), 100_000, "the caller gets the whole error")
}
