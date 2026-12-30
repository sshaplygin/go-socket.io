package engineio_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
)

// TestFailedPollingHandshake: a polling handshake that ends without OPEN, because its deadline has
// passed or its ConnInitor closed the session, is answered with an error, so that the client does
// not wait for a session. It has one RequestRejected, with the context of the handshake, and the
// HandshakeEnd after it.
func TestFailedPollingHandshake(t *testing.T) {
	for _, tc := range []struct {
		name, result string
		opts         func(log *hookLog) *engineio.Options
	}{
		{"the deadline of the request has passed", "init", func(*hookLog) *engineio.Options {
			return &engineio.Options{RequestChecker: func(r *http.Request) (http.Header, error) {
				<-r.Context().Done()
				return nil, nil
			}}
		}},
		{"ConnInitor closes the session", "closed", func(*hookLog) *engineio.Options {
			return &engineio.Options{ConnInitor: func(_ *http.Request, c engineio.Conn) { _ = c.Close() }}
		}},
		{"ConnInitor closes the session and returns later", "closed", func(log *hookLog) *engineio.Options {
			return &engineio.Options{ConnInitor: func(_ *http.Request, c engineio.Conn) {
				_ = c.Close()
				for start := time.Now(); len(log.find("HandshakeEnd")) == 0 && time.Since(start) < 5*time.Second; {
					time.Sleep(time.Millisecond)
				}
			}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var log hookLog
			opts := tc.opts(&log)
			opts.Hooks = log.hooks()
			f := newGuardFixture(t, opts, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if opts.RequestChecker != nil {
						ctx, cancel := context.WithDeadline(r.Context(), time.Now())
						defer cancel()
						r = r.WithContext(ctx)
					}
					next.ServeHTTP(w, r)
				})
			})
			status, body := request(t, http.MethodGet, f.url+"/?EIO=4&transport=polling", "", nil)
			require.Equal(t, http.StatusBadRequest, status, "body %q", body)
			require.JSONEq(t, badRequest, body)

			end := log.wait(t, "HandshakeEnd", 1)
			require.Equal(t, tc.result, end[0].result)
			rejected := log.find("RequestRejected")
			require.Len(t, rejected, 1)
			require.Equal(t, "init", rejected[0].result)
			require.Same(t, end[0].op, rejected[0].op, "the context of HandshakeStart")
			log.requirePaired(t)
			require.Len(t, f.rec.Find("engineio: request rejected"), 1)
			require.Zero(t, f.srv.Count())
			require.Empty(t, log.find("SessionOpen", "PacketWrite"), "nothing was sent")
		})
	}
}

// TestPollDeadline: a poll of an open session whose request reaches its deadline is answered with
// NOOP, and the session goes on.
func TestPollDeadline(t *testing.T) {
	f := newGuardFixture(t, &engineio.Options{})
	conn := f.openPolling(t)
	ctx, cancel := context.WithDeadline(context.Background(), time.Now())
	defer cancel()
	for range 2 {
		w := httptest.NewRecorder()
		f.srv.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/?EIO=4&transport=polling&sid="+conn.ID(), nil).WithContext(ctx))
		require.Equal(t, http.StatusOK, w.Code)
		require.Equal(t, "6", w.Body.String())
	}
	require.Empty(t, conn.(engineio.Lifecycle).CloseReason())
}
