package polling

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal/wallstep"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
)

// TestServerWriteDeadlineClockStep: a step of the system clock after SetWriteDeadline does not move the
// deadline of a response body, which is that of the same call on a net.Conn: one that has passed still
// fails the answer to a POST and the last packet of a poll, and one that is an hour ahead lets both
// through. A deadline without a monotonic reading, such as one that was built from a date, is an
// instant of the wall clock.
func TestServerWriteDeadlineClockStep(t *testing.T) {
	const passed, ahead = -time.Second, time.Hour
	stepped := func(left, step time.Duration) func(t *testing.T) time.Time {
		return func(t *testing.T) time.Time { return wallstep.Before(t, time.Now().Add(left), step) }
	}
	date := func(left time.Duration) func(t *testing.T) time.Time {
		return func(*testing.T) time.Time { return time.Now().Add(left).Round(0) }
	}
	for _, tc := range []struct {
		name     string
		deadline func(t *testing.T) time.Time
		sent     bool
	}{
		{"ahead, the clock steps forward", stepped(ahead, 2*time.Hour), true},
		{"passed, the clock steps back", stepped(passed, -2*time.Hour), false},
		{"ahead, a date", date(ahead), true},
		{"passed, a date", date(passed), false},
	} {
		t.Run(tc.name+"/POST", func(t *testing.T) {
			conn := handshakeConn()
			srv := httptest.NewServer(conn)
			t.Cleanup(srv.Close)
			t.Cleanup(func() { _ = conn.Close() })
			go func() { // the reader of the session; it ends with conn
				for {
					_, _, r, err := conn.NextReader()
					if err != nil {
						return
					}
					_ = r.Close()
				}
			}()
			require.NoError(t, conn.SetWriteDeadline(tc.deadline(t)))
			client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: 10 * time.Second}
			resp, err := client.Post(srv.URL, contentType, strings.NewReader("4hi"))
			if !tc.sent {
				if err == nil {
					_ = resp.Body.Close()
				}
				require.Error(t, err, "the answer was sent after its deadline")
				return
			}
			require.NoError(t, err, "the answer was not sent before its deadline")
			defer func() { _ = resp.Body.Close() }()
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.Equal(t, "ok", string(body))
		})
		t.Run(tc.name+"/last packet of a poll", func(t *testing.T) {
			conn := handshakeConn()
			t.Cleanup(func() { _ = conn.Close() })
			waiting := make(chan *httptest.ResponseRecorder, 1)
			go func() {
				w := httptest.NewRecorder()
				conn.ServeHTTP(w, pollRequest(http.MethodGet))
				waiting <- w
			}()
			w, err := conn.NextWriter(frame.String, packet.MESSAGE) // returns once the poll waits
			require.NoError(t, err)
			require.NoError(t, conn.SetWriteDeadline(tc.deadline(t)))
			require.NoError(t, conn.Close())
			require.Error(t, w.Close())
			select {
			case w := <-waiting:
				if tc.sent {
					require.Equal(t, http.StatusOK, w.Code)
					require.Equal(t, string(packet.CLOSE.StringByte()), w.Body.String())
				} else {
					require.Equal(t, http.StatusInternalServerError, w.Code)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("the poll was not answered")
			}
		})
	}
}
