package socketio

import (
	"context"
	"errors"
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

// TestRefusedRecordExits: the record of a refused CONNECT is written on the reader. A log handler
// that ends the goroutine there ends the session, and leaves nothing that a later Shutdown waits
// for.
func TestRefusedRecordExits(t *testing.T) {
	var once sync.Once
	f := start(t, Options{})
	f.log.watch("socketio: unhandled error", func() { once.Do(runtime.Goexit) })
	p := f.dial(nil)
	p.send("0/none,")
	for p.next() != "closed" { // the answer can come before
	}
	require.NoError(t, f.shutdown())
}

// TestForgottenComma: the payload of a CONNECT without the comma behind the namespace is a part of the
// name for the parser. The client reads it back, but no hook, record or preview has it.
func TestForgottenComma(t *testing.T) {
	// JSON admits white space behind the brace.
	for _, payload := range []string{`{"token":"SECRET"}`, `{ "token": "SECRET" }`} {
		o, log := &observer{}, newSink(logger.LevelTrace)
		opts := Options{Logger: slog.New(log), Engine: engineio.Options{PayloadPreviewBytes: 256}}
		o.watch(&opts)
		f := start(t, opts)
		f.namespace("/admin")
		p := f.dial(nil)
		p.send("0/admin" + payload)
		require.Equal(t, "4/admin"+payload+`,{"message":"Invalid namespace"}`, p.next())
		require.NoError(t, f.srv.Shutdown(bg))
		quiesce(t)
		require.Equal(t, "/admin{...", of[SocketInfo](o.find("ConnectStart")[0]).Namespace, payload)
		require.NotContains(t, fmt.Sprint(log.records()), "SECRET", payload)
		require.Len(t, log.find("socketio: unhandled error", "nsp", "/admin{...", "err", "Invalid namespace"), 1, payload)
		for _, c := range o.all() {
			require.NotContains(t, fmt.Sprintf("%s", c.args), "SECRET", "%s of %s", c.hook, payload)
		}
	}
}

// TestForgottenCommaLater: the packets that follow such a CONNECT have the same name. Their records cut it,
// unless a namespace has it.
func TestForgottenCommaLater(t *testing.T) {
	const name, shown = `/room/1{"token":"SECRET"}`, `/room/1{...`
	const dropped, failed = "DEBUG socketio: packet dropped nsp=", "WARN socketio: unhandled error nsp="
	unknown := failed + shown + " err=Invalid namespace"
	down := failed + shown + ` err=socketio: namespace "` + shown + `": down`
	for _, tt := range []struct {
		name       string
		registered bool  // by the application
		setup      error // of a rule for the name; nil: there is no rule
		connect    bool  // the client sends the CONNECT first
		send       string
		want       []string
	}{
		{"EVENT", false, nil, true, `2` + name + `,["e"]`, []string{unknown, dropped + shown + " type=EVENT"}},
		{"ACK", false, nil, true, `3` + name + `,1[]`, []string{unknown, dropped + shown + " type=ACK"}},
		{"EVENT after a failed Setup", false, errors.New("down"), true, `2` + name + `,["e"]`, []string{down, dropped + shown + " type=EVENT"}},
		{"DISCONNECT", false, nil, true, `1` + name + `,`, []string{unknown, failed + shown + " err=" + errNotConnected.Error()}},
		{"CONNECT_ERROR", false, nil, true, `4` + name + `,{}`, []string{unknown, failed + shown + " err=" + errConnectError.Error()}},
		{"EVENT first", false, nil, false, `2` + name + `,["e"]`, []string{failed + shown + " err=" + errBeforeConnect.Error()}},
		{"EVENT for a registered name", true, nil, false, `2` + name + `,["e"]`, []string{dropped + name + " type=EVENT"}},
		{"DISCONNECT for a registered name", true, nil, false, `1` + name + `,`, []string{failed + name + " err=" + errNotConnected.Error()}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := start(t, Options{})
			if tt.setup != nil {
				f.rule(DynamicNamespace{Pattern: "p", Match: under("/room/"), Setup: func(context.Context, *Namespace) error { return tt.setup }})
			}
			p := f.dial(nil)
			if tt.registered {
				f.namespace(name)
				f.namespace("/")
				f.connect(p, "/")
			}
			if tt.connect {
				p.send("0" + name)
				require.Contains(t, p.next(), "4"+name+",")
			}
			p.send(tt.send)
			require.Eventually(t, func() bool { return len(f.log.all()) >= len(tt.want) }, waitFor, time.Millisecond)
			require.ElementsMatch(t, tt.want, f.log.all()) // a task writes its record behind the answer
		})
	}

	// The name is whole only once the namespace is registered, not while a rule creates it.
	t.Run("EVENT during the creation", func(t *testing.T) {
		f := start(t, Options{ConnectTimeout: time.Hour})
		entered, release := make(chan struct{}), make(chan struct{})
		f.rule(DynamicNamespace{Pattern: "p", Match: under("/room/"), Setup: func(ctx context.Context, _ *Namespace) error {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done(): // the test has failed
			}
			return nil
		}})
		p := f.dial(nil)
		p.send("0" + name)
		receive(t, entered)
		p.send(`2` + name + `,["e"]`)
		require.Eventually(t, func() bool { return len(f.log.all()) > 0 }, waitFor, time.Millisecond)
		require.Equal(t, []string{dropped + shown + " type=EVENT"}, f.log.all())
		close(release)
		ackedID(t, "0"+name+",", p.next())
	})
}

// TestLeaveBurst: a client can leave more namespaces at once than may have a handler that runs on,
// whatever the server has to call for each, and whether or not their handlers have run before.
func TestLeaveBurst(t *testing.T) {
	oneProcessor(t)
	for _, tt := range []struct {
		name   string
		hooks  *Hooks
		left   bool
		events bool
	}{
		{"record only", nil, false, false}, {"hooks", noopHooks(), false, false}, {"OnDisconnect", nil, true, false},
		{"hooks, after an event", noopHooks(), false, true}, {"OnDisconnect, after an event", nil, true, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			const n = maxOutlived + 16
			f := start(t, Options{Hooks: tt.hooks})
			p := f.poller()
			left := make(ends, 256)
			var events, leave []string
			for i := range n {
				nsp := f.namespace(fmt.Sprint("/", i))
				if tt.left {
					require.NoError(t, nsp.OnDisconnect(left.run))
				}
				require.Equal(t, http.StatusOK, p.post("40"+nsp.name+","))
				p.answers(1, `"sid"`)
				events = append(events, "42"+nsp.name+`,["e"]`)
				leave = append(leave, "41"+nsp.name+",")
			}
			if tt.events { // each worker runs and rests before its socket ends
				require.Equal(t, http.StatusOK, p.post(events...))
				f.idle()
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

// hookWait is the time of a Shutdown that is to meet a hook which does not return. It is enough for
// all that Shutdown waits for besides; when it is not, a test passes all the same.
const hookWait = 100 * time.Millisecond

// shutdownWithin calls Shutdown with a ctx that has not ended and ends after d.
func shutdownWithin(s *Server, d time.Duration) error {
	ctx, cancel := context.WithTimeout(bg, d)
	defer cancel()
	return s.Shutdown(ctx)
}

// TestShutdownWaitsForHooks: a nil error of Shutdown means that every hook that the server calls on a
// goroutine of its own has returned, and that every start has had its end.
func TestShutdownWaitsForHooks(t *testing.T) {
	handled := func(f *fixture, _ func(func())) {
		p := f.dial(nil)
		f.connect(p, "/")
		p.send(`2["e"]`)
	}
	connect := func(f *fixture, _ func(func())) { f.dial(nil).send("0") }
	request := func(query string) func(f *fixture, blocks func(func())) {
		return func(f *fixture, blocks func(func())) {
			blocks(func() {
				if resp, err := http.Get(f.url + query); err == nil {
					_ = resp.Body.Close()
				}
			})
		}
	}
	handshake := request("?EIO=4&transport=polling")
	// Each makes the server call the hook that its name begins with. What can wait for the hook runs
	// in blocks.
	for name, reach := range map[string]func(f *fixture, blocks func(func())){
		"HandshakeStart":         handshake,
		"HandshakeEnd":           handshake,
		"HandshakeEnd, rejected": request("?EIO=3&transport=polling"),
		"SessionOpen":            handshake,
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
		"EventStart":   handled,
		"EventEnd":     handled,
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
		"WriteBufferFull, of a sender": func(f *fixture, blocks func(func())) {
			_, s := f.connectPoller() // it does not poll either
			blocks(func() {
				for s.SendPacket(bg, event(`["e"]`)) == nil {
				}
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			hook, _, _ := strings.Cut(name, ",")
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
			// Its ctx has not ended when it is called, so it claims the hooks, and only the hook is left
			// when its ctx ends.
			require.ErrorIs(t, shutdownWithin(f.srv, hookWait), context.DeadlineExceeded, "the hook runs")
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
		require.NoError(t, shutdownWithin(f.srv, waitFor), "while its hook runs")
		h.open()
		require.Equal(t, http.StatusServiceUnavailable, receive(t, answered))
		require.NoError(t, shutdownWithin(f.srv, waitFor), "after its hook, which has returned another context")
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
			require.NoError(t, shutdownWithin(f.srv, waitFor), hook)
		}
	})

	// The godoc of Close lets a SessionClose hook call it: Close does not wait for the connection
	// that Shutdown is closing, whose hook this is.
	t.Run("Close in SessionClose", func(t *testing.T) {
		var srv *Server
		closed := make(chan error, 1)
		f := start(t, Options{Engine: engineio.Options{Hooks: &engineio.Hooks{
			SessionClose: func(context.Context, engineio.SessionInfo, engineio.CloseReason, error, time.Duration) {
				closed <- srv.Close()
			},
		}}})
		srv = f.srv
		f.namespace("/")
		f.connect(f.dial(nil), "/")
		result := make(chan error, 1)
		go func() { result <- f.srv.Shutdown(bg) }()
		require.NoError(t, receive(t, closed))
		require.NoError(t, receive(t, result))
	})
}
