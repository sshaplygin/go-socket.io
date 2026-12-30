package socketio

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

// oneProcessor lets a goroutine that the reader starts run only when the reader waits.
func oneProcessor(t *testing.T) {
	before := runtime.GOMAXPROCS(1)
	t.Cleanup(func() { runtime.GOMAXPROCS(before) })
}

// noopHooks are hooks of an application that return at once.
func noopHooks() *Hooks { return &Hooks{Emit: func(context.Context, EmitInfo) {}} }

// answers polls until p has got n packets that hold text.
func (p *poller) answers(n int, text string) {
	p.t.Helper()
	for got := 0; got < n; {
		status, body := p.get()
		require.Equal(p.t, http.StatusOK, status, "%d of %d answers, then %s", got, n, body)
		got += strings.Count(body, text)
	}
}

// TestRefusedBurst: every CONNECT that a client sends at once and the server refuses has its answer,
// and the session goes on, also when the goroutines that report them have not started yet.
func TestRefusedBurst(t *testing.T) {
	oneProcessor(t)
	for name, hooks := range map[string]*Hooks{"no hooks": nil, "hooks": noopHooks()} {
		t.Run(name+", unknown namespaces", func(t *testing.T) {
			const n = 4 * maxWaiting
			f := start(t, Options{Hooks: hooks})
			p := f.poller()
			var packets []string
			for i := range n {
				packets = append(packets, fmt.Sprintf("40/none%d,", i))
			}
			require.Equal(t, http.StatusOK, p.post(packets...))
			p.answers(n, `{"message":"Invalid namespace"}`)
			require.Equal(t, 1, f.srv.Count())
		})
		t.Run(name+", too many at a time", func(t *testing.T) {
			const slots, refused = 4, maxWaiting + 8
			f := start(t, Options{Hooks: hooks, ConnectTimeout: time.Hour})
			h := newHold(t)
			p := f.poller()
			var packets []string
			for i := range slots + maxWaiting + refused {
				f.use(f.namespace(fmt.Sprint("/", i)), h.middleware)
				packets = append(packets, fmt.Sprintf("40/%d,", i))
			}
			require.Equal(t, http.StatusOK, p.post(packets...))
			p.answers(refused, refusedError)
			require.Equal(t, 1, f.srv.Count())
			h.open()
		})
	}
}

// TestForgottenComma: the payload of a CONNECT without the comma behind the namespace is a part of the
// name for the parser. The client reads it back, but no hook, record or preview has it.
func TestForgottenComma(t *testing.T) {
	o, log := &observer{}, newSink(logger.LevelTrace)
	opts := Options{Logger: slog.New(log), Engine: engineio.Options{PayloadPreviewBytes: 256}}
	o.watch(&opts)
	f := start(t, opts)
	f.namespace("/admin")
	p := f.dial(nil)
	p.send(`0/admin{"token":"SECRET"}`)
	require.Equal(t, `4/admin{"token":"SECRET"},{"message":"Invalid namespace"}`, p.next())
	require.NoError(t, f.srv.Shutdown(bg))
	quiesce(t)
	require.Equal(t, "/admin{...", of[SocketInfo](o.find("ConnectStart")[0]).Namespace)
	require.NotContains(t, fmt.Sprint(log.records()), "SECRET")
	require.Len(t, log.find("socketio: unhandled error", "nsp", "/admin{...", "err", "Invalid namespace"), 1)
	for _, c := range o.all() {
		require.NotContains(t, fmt.Sprintf("%s", c.args), "SECRET", c.hook)
	}
}

// TestLeaveBurst: a client can leave more namespaces at once than may have a handler that runs on,
// whatever the server has to call for each.
func TestLeaveBurst(t *testing.T) {
	oneProcessor(t)
	for _, tt := range []struct {
		name  string
		hooks *Hooks
		left  bool
	}{{"record only", nil, false}, {"hooks", noopHooks(), false}, {"OnDisconnect", nil, true}} {
		t.Run(tt.name, func(t *testing.T) {
			const n = maxOutlived + 16
			f := start(t, Options{Hooks: tt.hooks})
			p := f.poller()
			left := make(ends, 256)
			var leave []string
			for i := range n {
				nsp := f.namespace(fmt.Sprint("/", i))
				if tt.left {
					require.NoError(t, nsp.OnDisconnect(left.run))
				}
				require.Equal(t, http.StatusOK, p.post("40"+nsp.name+","))
				p.answers(1, `"sid"`)
				leave = append(leave, "41"+nsp.name+",")
			}
			require.Equal(t, http.StatusOK, p.post(leave...))
			require.Equal(t, http.StatusOK, p.post("40/none,"))
			p.answers(1, "Invalid namespace")
			f.idle()
			if tt.left {
				require.Len(t, left, n)
			}
		})
	}
}

// TestSlowDisconnectHooks: an application with hooks and without OnDisconnect has the same bound of
// ended sockets as one with OnDisconnect.
func TestSlowDisconnectHooks(t *testing.T) {
	h := newHold(t)
	f := start(t, Options{Hooks: &Hooks{Disconnect: func(ctx context.Context, _ SocketInfo, _ string, _ time.Duration) { _ = h.run(ctx, nil) }}})
	f.namespace("/")
	p := f.dial(nil)
	ses := f.opened(p)
	leave := func() {
		f.connect(p, "/")
		p.send("1")
		h.next()
	}
	for range maxOutlived {
		leave()
	}
	p.alive()
	leave()
	receive(t, ses.done)
	require.Equal(t, reasonHandlerQueueFull, ses.endReason())
	h.open()
	f.idle()
}

// TestDiscardedEventMemory: a discarded event that waits for its hooks holds a bounded part of its
// name, not the name that the client sent.
func TestDiscardedEventMemory(t *testing.T) {
	heap := func() int64 {
		runtime.GC()
		runtime.GC() // what a sync.Pool has kept
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return int64(m.HeapAlloc)
	}
	for name, packet := range map[string]string{"plain": `2["%s"]`, "escaped": `2["\n%s"]`} {
		t.Run(name, func(t *testing.T) {
			f := start(t, Options{Logger: slog.New(slog.DiscardHandler)})
			h := f.blocker(f.namespace("/"))
			p := f.dial(nil)
			const events, size = 16, 64 << 10
			long := fmt.Sprintf(packet, strings.Repeat("n", size))
			s := f.connect(p, "/")
			p.send(`2["runs"]`)
			h.next()
			before := heap()
			for range events {
				p.send(long)
			}
			f.waitingEvents(s, events)
			p.send("1")
			f.endedFor(s, leftFirst)
			p.alive() // the reader holds no packet of a socket
			require.Less(t, heap()-before, int64(events*size/2))
			h.open()
		})
	}
}

// TestShutdownWaitsForHooks: a nil error of Shutdown means that every hook that the server calls on a
// goroutine of its own has returned, and that every start has had its end.
func TestShutdownWaitsForHooks(t *testing.T) {
	ended, cancel := context.WithCancel(bg)
	cancel()
	event := func(f *fixture, _ func(func())) {
		p := f.dial(nil)
		f.connect(p, "/")
		p.send(`2["e"]`)
	}
	connect := func(f *fixture, _ func(func())) { f.dial(nil).send("0") }
	handshake := func(f *fixture, blocks func(func())) {
		blocks(func() {
			if resp, err := http.Get(f.url + "?EIO=4&transport=polling"); err == nil {
				_ = resp.Body.Close()
			}
		})
	}
	// Each makes the server call the hook. What can wait for the hook runs in blocks.
	for hook, reach := range map[string]func(f *fixture, blocks func(func())){
		"HandshakeStart": handshake,
		"HandshakeEnd":   handshake,
		"SessionOpen":    handshake,
		"UpgradeStart": func(f *fixture, blocks func(func())) {
			u, err := url.Parse(f.url + "?EIO=4&transport=websocket&sid=" + f.poller().sid)
			require.NoError(t, err)
			blocks(func() {
				if ws, err := websocket.Default.Dial(u, nil); err == nil {
					_ = ws.Close()
				}
			})
		},
		"UpgradeEnd":   func(f *fixture, _ func(func())) { f.poller().upgrade(f) },
		"SessionClose": func(f *fixture, _ func(func())) { _ = f.dial(nil).conn.Close() },
		"ConnectStart": connect,
		"ConnectEnd":   connect,
		"EventStart":   event,
		"EventEnd":     event,
		"Disconnect": func(f *fixture, _ func(func())) {
			p := f.dial(nil)
			f.connect(p, "/")
			p.send("1")
		},
		"WriteBufferFull": func(f *fixture, blocks func(func())) {
			p := f.poller() // it does not poll, so the answers overflow the queue on the reader
			blocks(func() {
				resp, err := http.Post(p.url, "text/plain;charset=UTF-8", strings.NewReader("40/a,\x1e40/b,\x1e40/c,\x1e40/d,\x1e40/e,"))
				if err == nil {
					_ = resp.Body.Close()
				}
			})
		},
	} {
		t.Run(hook, func(t *testing.T) {
			h := newHold(t)
			defer h.open() // before the end of the server
			o := &observer{onCall: func(c hookCall) {
				if c.hook == hook {
					_ = h.run(c.ctx, nil)
				}
			}}
			opts := Options{OutboundQueueGroups: 2}
			o.watch(&opts)
			f := start(t, opts)
			f.namespace("/")
			var blocked sync.WaitGroup
			reach(f, func(call func()) { blocked.Go(call) })
			receive(t, h.entered)
			result := make(chan error, 1)
			go func() { result <- f.srv.Shutdown(bg) }()
			require.Eventually(t, func() bool {
				for _, n := range []*userCode{&f.srv.userCode, f.srv.engaged} {
					n.mu.Lock()
					waited := n.none != nil
					n.mu.Unlock()
					if waited {
						return true
					}
				}
				return false
			}, waitFor, time.Millisecond, "Shutdown waits for no hook")
			require.ErrorIs(t, f.srv.Shutdown(ended), context.Canceled, "the hook runs")
			require.Empty(t, result)
			h.open()
			require.NoError(t, receive(t, result))
			require.NotEmpty(t, o.find(hook)) // the call is kept when it returns
			o.balanced(t)
			blocked.Wait()
		})
	}

	// The handshakes that the server refuses meanwhile do not hold it, however long their hooks take.
	t.Run("refused handshake", func(t *testing.T) {
		h := newHold(t)
		defer h.open()
		opts := Options{Engine: engineio.Options{Hooks: &engineio.Hooks{
			HandshakeStart: func(context.Context, *http.Request) context.Context { _ = h.run(bg, nil); return bg },
		}}}
		f := start(t, opts)
		require.NoError(t, f.srv.Shutdown(bg))
		answered := make(chan int, 1)
		go func() {
			w := httptest.NewRecorder()
			f.srv.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/socket.io/?EIO=4&transport=polling", nil))
			answered <- w.Code
		}()
		receive(t, h.entered)
		require.NoError(t, f.srv.Shutdown(ended))
		h.open()
		require.Equal(t, http.StatusServiceUnavailable, receive(t, answered))
		require.NoError(t, f.srv.Shutdown(ended))
	})

	// net/http recovers a panic on a request, which then has no HandshakeEnd.
	t.Run("panic", func(t *testing.T) {
		for _, hook := range []string{"HandshakeStart", "HandshakeEnd"} {
			o := &observer{onCall: func(c hookCall) {
				if c.hook == hook {
					panic(http.ErrAbortHandler)
				}
			}}
			opts := Options{}
			o.watch(&opts)
			f := start(t, opts)
			require.Panics(t, func() {
				f.srv.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/socket.io/?EIO=3", nil))
			})
			require.NoError(t, f.srv.Shutdown(ended))
		}
	})
}
