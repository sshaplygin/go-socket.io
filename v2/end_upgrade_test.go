package socketio

import (
	"bufio"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
)

// noDeadlines hides the deadlines of a ResponseWriter, as the wrapper of a middleware without
// Unwrap does.
type noDeadlines struct{ http.ResponseWriter }

func (w noDeadlines) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return w.ResponseWriter.(http.Hijacker).Hijack()
}

// TestShutdownDuringUpgrade: a session whose upgrade is in progress, or whose client keeps a POST
// open beside a complete upgrade, does not hold Shutdown. Engine.IO reports the close of a session
// after the end of its upgrade, and no step of an upgrade waits for the client once the session is
// closed.
func TestShutdownDuringUpgrade(t *testing.T) {
	wrapped := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { next.ServeHTTP(noDeadlines{w}, r) })
	}
	plain := func(next http.Handler) http.Handler { return next }
	for _, stage := range []string{"no probe", "probe", "UPGRADE beside an unfinished POST"} {
		for _, hooks := range []bool{false, true} {
			for name, wrap := range map[string]func(http.Handler) http.Handler{"deadlines": plain, "no deadlines": wrapped} {
				t.Run(fmt.Sprintf("%s/hooks=%v/%s", stage, hooks, name), func(t *testing.T) {
					o := &observer{}
					log := newSink(slog.LevelDebug)
					// Nothing but Shutdown ends the session or its upgrade.
					opts := Options{Logger: slog.New(log)}
					if hooks {
						o.watch(&opts)
					}
					opts.Engine.PingInterval, opts.Engine.UpgradeTimeout = time.Hour, time.Hour
					f := start(t, opts, wrap)
					f.namespace("/")
					p := f.poller()
					f.join(p)
					logged := func(message string) func() bool {
						return func() bool { return len(log.find(message)) == 1 }
					}
					switch stage {
					case "no probe":
						p.websocket(f)
						require.Eventually(t, logged("engineio: upgrade start"), waitFor, time.Millisecond)
					case "probe":
						ws := p.websocket(f)
						w, err := ws.NextWriter(frame.String, packet.PING)
						require.NoError(t, err)
						_, err = io.WriteString(w, "probe")
						require.NoError(t, err)
						require.NoError(t, w.Close())
						_, pt, r, err := ws.NextReader()
						require.NoError(t, err)
						require.Equal(t, packet.PONG, pt)
						require.NoError(t, r.Close())
					default:
						u, err := url.Parse(p.url)
						require.NoError(t, err)
						c, err := net.Dial("tcp", u.Host)
						require.NoError(t, err)
						defer func() { _ = c.Close() }()
						_, err = fmt.Fprintf(c, "POST %s HTTP/1.1\r\nHost: x\r\nContent-Type: text/plain; charset=UTF-8\r\nContent-Length: 100\r\n\r\n4", u.RequestURI())
						require.NoError(t, err)
						f.waitStack("payload.(*Payload).FeedIn(")
						p.upgrade(f)
						require.Eventually(t, logged("engineio: upgrade end"), waitFor, time.Millisecond)
					}
					require.NoError(t, f.shutdown())
					require.Zero(t, f.srv.Count())
					require.Len(t, log.find("engineio: upgrade end"), 1)
					require.Len(t, log.find("engineio: session close"), 1)
					o.balanced(t)
				})
			}
		}
	}
}
