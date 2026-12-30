package engineio_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
)

// noDeadlines hides the deadlines of a ResponseWriter, as the wrapper of a middleware without
// Unwrap does.
type noDeadlines struct{ http.ResponseWriter }

func (w noDeadlines) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return w.ResponseWriter.(http.Hijacker).Hijack()
}

// beginPost sends the header of a POST with a body of n bytes and the beginning of that body. The
// server has begun to serve it when it returns.
func (f *guardFixture) beginPost(t *testing.T, sid string, n int, begin string) net.Conn {
	t.Helper()
	u, err := url.Parse(f.url)
	require.NoError(t, err)
	c, err := net.Dial("tcp", u.Host)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	require.NoError(t, c.SetDeadline(time.Now().Add(20*time.Second)))
	_, err = fmt.Fprintf(c, "POST /?EIO=4&transport=polling&sid=%s HTTP/1.1\r\nHost: x\r\nContent-Length: %d\r\n\r\n%s", sid, n, begin)
	require.NoError(t, err)
	waitGoroutine(t, "the POST is served", func(s string) bool { return strings.Contains(s, "payload.(*Payload).FeedIn(") })
	return c
}

// feedWaits tells the stack of a FeedIn that has received its body and waits for the application to
// read it.
func feedWaits(stack string) bool {
	lines := strings.SplitN(stack, "\n", 3)
	return len(lines) == 3 && strings.Contains(lines[0], "[select") && strings.Contains(lines[1], "payload.(*Payload).FeedIn(")
}

// TestUpgradeDuringPost: a client that sends UPGRADE while it has a POST in progress cannot hold
// the upgrade with it. A body that has not arrived is dropped, as the Node server aborts the
// request, whether or not the ResponseWriter has a read deadline to end it. An upgrade that
// waits until the application has read a body that has arrived ends with the session.
func TestUpgradeDuringPost(t *testing.T) {
	wrapped := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { next.ServeHTTP(noDeadlines{w}, r) })
	}
	plain := func(next http.Handler) http.Handler { return next }
	for name, wrap := range map[string]func(http.Handler) http.Handler{"deadlines": plain, "no deadlines": wrapped} {
		for _, body := range []string{"unfinished", "unread"} {
			t.Run(name+"/"+body, func(t *testing.T) {
				var log hookLog
				f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks(), PingInterval: time.Hour, UpgradeTimeout: time.Hour}, wrap)
				conn := f.openPolling(t)
				ws, err := f.dial(t, conn.ID(), nil)
				require.NoError(t, err)
				sendProbe(t, ws)

				if body == "unfinished" {
					c := f.beginPost(t, conn.ID(), 3, "4a")
					writePacket(t, ws, packet.UPGRADE, "")
					require.Equal(t, "ok", log.wait(t, "UpgradeEnd", 1)[0].result)
					_, err := c.Write([]byte("b"))
					require.NoError(t, err)
					resp, err := http.ReadResponse(bufio.NewReader(c), nil)
					require.NoError(t, err)
					require.NoError(t, resp.Body.Close())
					require.Equal(t, http.StatusBadRequest, resp.StatusCode, "the packets are lost")
					require.Equal(t, "post", log.wait(t, "RequestRejected", 1)[0].result)

					writePacket(t, ws, packet.MESSAGE, "next")
					_, r, err := conn.NextReader()
					require.NoError(t, err)
					require.NoError(t, r.Close())
					require.NoError(t, conn.Close())
				} else {
					f.beginPost(t, conn.ID(), 2, "4a")
					waitGoroutine(t, "the body has been received", feedWaits)
					writePacket(t, ws, packet.UPGRADE, "")
					waitGoroutine(t, "the upgrade waits", func(s string) bool { return strings.Contains(s, "payload.(*pauser).Pause(") })
					require.NoError(t, conn.Close())
					require.Equal(t, "closed", log.wait(t, "UpgradeEnd", 1)[0].result)
				}
				require.Equal(t, "forced close", log.wait(t, "SessionClose", 1)[0].result)
				_, err = nextType(ws, 10*time.Second)
				require.Error(t, err)
				log.requirePaired(t)
			})
		}
	}
}

// TestFailedUpgradesLeaveOneNoop: however many upgrades of a session have failed after their probe,
// one NOOP waits for the next poll, and it answers the polls of the upgrade that runs then.
func TestFailedUpgradesLeaveOneNoop(t *testing.T) {
	var log hookLog
	f := newGuardFixture(t, &engineio.Options{Hooks: log.hooks(), PingInterval: time.Hour})
	conn := f.openPolling(t)
	noops := func() (n int) {
		for _, s := range engineGoroutines(nil) {
			if strings.Contains(s, "session.(*Session).sendNoops(") {
				n++
			}
		}
		return n
	}
	for i := range 5 {
		ws, err := f.dial(t, conn.ID(), nil)
		require.NoError(t, err)
		sendProbe(t, ws)
		writePacket(t, ws, packet.NOOP, "") // instead of UPGRADE
		require.Equal(t, "error", log.wait(t, "UpgradeEnd", i+1)[i].result)
		require.Eventually(t, func() bool { return noops() == 1 }, 5*time.Second, time.Millisecond)
	}
	ws, err := f.dial(t, conn.ID(), nil)
	require.NoError(t, err)
	sendProbe(t, ws)
	waitGoroutine(t, "the upgrade waits for UPGRADE", func(s string) bool { return strings.Contains(s, "session.(*Session).awaitUpgrade(") })
	for range 3 {
		status, body := request(t, http.MethodGet, f.url+"/?EIO=4&transport=polling&sid="+conn.ID(), "", nil)
		require.Equal(t, http.StatusOK, status)
		require.Equal(t, "6", body)
	}
	writePacket(t, ws, packet.UPGRADE, "")
	require.Equal(t, "ok", log.wait(t, "UpgradeEnd", 6)[5].result)
	require.Eventually(t, func() bool { return noops() == 0 }, 5*time.Second, time.Millisecond)
}

// TestNoopsOfTheNextUpgrade: after a failed upgrade the server answers every poll of the next one with
// NOOP, so that the client can pause polling: when the goroutine of the NOOPs has ended with the
// failed upgrade, and when a hook has ended it with runtime.Goexit, whenever it does so.
func TestNoopsOfTheNextUpgrade(t *testing.T) {
	const (
		never     = "no Goexit"
		during    = "Goexit during the failed upgrade"
		between   = "Goexit after it"
		duringTwo = "Goexit during the next one"
	)
	for _, exit := range []string{never, during, between, duringTwo} {
		t.Run(exit, func(t *testing.T) {
			var log hookLog
			var once sync.Once
			entered, release, exited := make(chan string, 1), make(chan struct{}), make(chan struct{})
			h := log.hooks()
			h.PacketWrite = func(_ context.Context, _ engineio.SessionInfo, p engineio.PacketInfo) {
				if p.Type != packet.NOOP || exit == never {
					return
				}
				once.Do(func() {
					defer close(exited)
					entered <- string(debug.Stack())
					<-release
					runtime.Goexit()
				})
			}
			f := newGuardFixture(t, &engineio.Options{Hooks: h, PingInterval: time.Hour, UpgradeTimeout: time.Hour})
			conn := f.openPolling(t)
			poll := func() {
				t.Helper()
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				r, err := http.NewRequestWithContext(ctx, http.MethodGet, f.url+"/?EIO=4&transport=polling&sid="+conn.ID(), nil)
				require.NoError(t, err)
				r.Close = true
				resp, err := http.DefaultClient.Do(r)
				require.NoError(t, err, "no NOOP answers the poll")
				defer func() { _ = resp.Body.Close() }()
				body, err := io.ReadAll(resp.Body)
				require.NoError(t, err)
				require.Equal(t, "6", string(body))
			}
			start := func() transport.Conn {
				t.Helper()
				ws, err := f.dial(t, conn.ID(), nil)
				require.NoError(t, err)
				sendProbe(t, ws)
				waitGoroutine(t, "the upgrade waits for UPGRADE", func(s string) bool { return strings.Contains(s, "session.(*Session).awaitUpgrade(") })
				return ws
			}
			// The packets of a session are reported in order by whichever goroutine comes first, so
			// the hook of a NOOP is awaited while no upgrade can report it in place of sendNoops.
			inHook := func() {
				t.Helper()
				require.Contains(t, receive(t, entered, "PacketWrite of the NOOP"), "session.(*Session).sendNoops(")
			}
			leaveHook := func() {
				t.Helper()
				close(release)
				receive(t, exited, "the end of the hook")
			}
			endNoops := func() {
				t.Helper()
				inHook()
				leaveHook()
			}

			ws := start()
			if exit == during {
				poll()
				endNoops()
			}
			writePacket(t, ws, packet.NOOP, "") // instead of UPGRADE
			require.Equal(t, "error", log.wait(t, "UpgradeEnd", 1)[0].result)
			if exit != during {
				poll() // gets the NOOP that waits
			}
			switch exit {
			case never:
				require.Eventually(t, func() bool {
					for _, s := range engineGoroutines(nil) {
						if strings.Contains(s, "session.(*Session).sendNoops(") {
							return false
						}
					}
					return true
				}, 5*time.Second, time.Millisecond, "the NOOPs go on after the failed upgrade")
			case between:
				endNoops()
			case duringTwo:
				inHook()
			}

			ws = start()
			if exit == duringTwo {
				leaveHook()
			}
			for range 3 {
				poll()
			}
			writePacket(t, ws, packet.UPGRADE, "")
			require.Equal(t, "ok", log.wait(t, "UpgradeEnd", 2)[1].result)
		})
	}
}
