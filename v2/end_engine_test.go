package socketio

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

// onRecord is a slog.Handler that calls code for the records with message and keeps every record.
type onRecord struct {
	sink
	message string
	code    func()
}

func (h onRecord) Handle(ctx context.Context, r slog.Record) error {
	err := h.sink.Handle(ctx, r)
	if r.Message == h.message {
		h.code()
	}
	return err
}

func (h onRecord) WithAttrs(attrs []slog.Attr) slog.Handler {
	h.sink = h.sink.WithAttrs(attrs).(sink)
	return h
}

func (h onRecord) WithGroup(name string) slog.Handler {
	h.sink = h.sink.WithGroup(name).(sink)
	return h
}

// exitOnce returns code of the application that ends its goroutine when it is called first, with
// runtime.Goexit or with the panic that net/http recovers without a record, and does nothing
// later. reached is closed before it does so.
func exitOnce(panics bool) (code func(), reached <-chan struct{}) {
	var calls atomic.Int32
	hit := make(chan struct{})
	return func() {
		if calls.Add(1) > 1 {
			return
		}
		close(hit)
		if panics {
			panic(http.ErrAbortHandler)
		}
		runtime.Goexit()
	}, hit
}

// handshake sends a request that opens a session on polling, and reads the answer if there is one.
// A request that fails is no failure, because code of the application that ends the goroutine of
// the request cuts the connection: its error is in the output of the test.
func (f *fixture) handshake(query string) {
	resp, err := http.Get(f.url + query)
	if err != nil {
		f.t.Logf("handshake %s: %v", query, err)
		return
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
}

// shutdown calls Shutdown without a time bound and returns its result, or fails the test when it
// does not return.
func (f *fixture) shutdown() error {
	f.t.Helper()
	result := make(chan error, 1)
	go func() { result <- f.srv.Shutdown(bg) }()
	return receive(f.t, result)
}

// TestShutdownAfterExit: Engine.IO counts the handshakes and the sessions that Shutdown waits for
// in deferred calls. So code of the application that panics on a request or ends its goroutine with
// runtime.Goexit, once and in any hook, record or option of Engine.IO, leaves nothing in the count:
// a Shutdown without a time bound returns nil, with and without Options.Engine.Hooks.
func TestShutdownAfterExit(t *testing.T) {
	const accepted, rejected = "?EIO=4&transport=polling", "?EIO=3&transport=polling"
	opens := func(query string) func(f *fixture) { return func(f *fixture) { f.handshake(query) } }
	leaves := func(f *fixture) { _ = f.dial(nil).conn.Close() }
	// The client opens the connection of an upgrade and closes it before its probe.
	upgradeFails := func(f *fixture) {
		u, err := url.Parse(f.url + "?EIO=4&transport=websocket&sid=" + f.poller().sid)
		require.NoError(f.t, err)
		ws, err := websocket.Default.Dial(u, nil)
		require.NoError(f.t, err)
		require.NoError(f.t, ws.Close())
	}
	// The client opens the connection of an upgrade and sends nothing. Shutdown then closes the
	// session, whose close Engine.IO reports at the end of the upgrade, on its goroutine.
	upgrades := func(f *fixture) {
		f.poller().websocket(f)
		f.waitStack("session.(*Session).probed(")
	}
	type exit struct {
		name   string
		panics bool
		late   bool                                   // the code runs when Shutdown closes the session
		record string                                 // the log handler exits in this record, or
		hook   func(h *engineio.Hooks, code func())   // a hook does, or
		option func(o *engineio.Options, code func()) // a function of the options
		reach  func(f *fixture)
	}
	cases := []exit{
		{name: "record of the close", record: "engineio: session close", reach: leaves},
		{name: "record of the opening", record: "engineio: session open", reach: opens(accepted)},
		{name: "record of the start", record: "engineio: handshake start", reach: opens(accepted)},
		{name: "record of the start, panic", panics: true, record: "engineio: handshake start", reach: opens(accepted)},
		{name: "record of the end", record: "engineio: handshake end", reach: opens(accepted)},
		{name: "record of the end, rejected, panic", panics: true, record: "engineio: handshake end", reach: opens(rejected)},
		{name: "record of the rejection, panic", panics: true, record: "engineio: request rejected", reach: opens(rejected)},
		{name: "record of the close after an upgrade", late: true, record: "engineio: session close", reach: upgrades},
		{name: "record of a failed probe", record: "engineio: upgrade probe failed", reach: upgradeFails},
		{name: "record of the end of an upgrade", record: "engineio: upgrade end", reach: upgradeFails},
		{name: "HandshakeStart, panic", panics: true, reach: opens(accepted), hook: func(h *engineio.Hooks, code func()) {
			h.HandshakeStart = func(ctx context.Context, _ *http.Request) context.Context { code(); return ctx }
		}},
		{name: "HandshakeEnd", reach: opens(accepted), hook: func(h *engineio.Hooks, code func()) {
			h.HandshakeEnd = func(context.Context, engineio.SessionInfo, engineio.HandshakeResult) { code() }
		}},
		{name: "SessionOpen", reach: opens(accepted), hook: func(h *engineio.Hooks, code func()) {
			h.SessionOpen = func(ctx context.Context, _ engineio.SessionInfo) context.Context { code(); return ctx }
		}},
		{name: "SessionClose", reach: leaves, hook: func(h *engineio.Hooks, code func()) {
			h.SessionClose = func(context.Context, engineio.SessionInfo, engineio.CloseReason, error, time.Duration) { code() }
		}},
		{name: "SessionClose after an upgrade", late: true, reach: upgrades, hook: func(h *engineio.Hooks, code func()) {
			h.SessionClose = func(context.Context, engineio.SessionInfo, engineio.CloseReason, error, time.Duration) { code() }
		}},
		{name: "UpgradeEnd", reach: upgradeFails, hook: func(h *engineio.Hooks, code func()) {
			h.UpgradeEnd = func(context.Context, engineio.SessionInfo, string, string, error) { code() }
		}},
	}
	for _, panics := range []bool{false, true} {
		suffix := ""
		if panics {
			suffix = ", panic"
		}
		cases = append(cases,
			exit{name: "RequestChecker" + suffix, panics: panics, reach: opens(accepted), option: func(o *engineio.Options, code func()) {
				o.RequestChecker = func(*http.Request) (http.Header, error) { code(); return nil, nil }
			}},
			exit{name: "ConnInitor" + suffix, panics: panics, reach: opens(accepted), option: func(o *engineio.Options, code func()) {
				o.ConnInitor = func(*http.Request, engineio.Conn) { code() }
			}},
		)
	}
	for _, c := range cases {
		for _, hooks := range []string{"no Engine.Hooks", "Engine.Hooks"} {
			if c.hook != nil && hooks == "no Engine.Hooks" {
				continue
			}
			t.Run(c.name+"/"+hooks, func(t *testing.T) {
				code, reached := exitOnce(c.panics)
				var opts Options
				if hooks == "Engine.Hooks" {
					opts.Engine.Hooks = &engineio.Hooks{} // an empty value too makes the server observe
				}
				if c.hook != nil {
					c.hook(opts.Engine.Hooks, code)
				}
				if c.option != nil {
					c.option(&opts.Engine, code)
				}
				f := start(t, opts)
				if c.record != "" {
					f.log.watch(c.record, code)
				}
				c.reach(f)
				if !c.late {
					receive(t, reached)
				}
				require.NoError(t, f.shutdown())
				receive(t, reached)
				require.NoError(t, f.shutdown(), "again")
				// The goroutine that the code ended removes its session after it has left the count.
				require.Eventually(t, func() bool { return f.srv.Count() == 0 }, waitFor, time.Millisecond)
			})
		}
	}
}

// TestShutdownCountsHandshakes: a handshake that the server did not refuse is one that Shutdown
// waits for, from the moment in which Engine.IO finds its server open until the request has
// returned and the session, which the server then closes, has reported its close. A nil error
// of Shutdown is followed by no hook and no record of it, with and without Options.Engine.Hooks.
// A ctx that has ended already is no error, as for every hook of a connection.
func TestShutdownCountsHandshakes(t *testing.T) {
	const (
		started, ended = "engineio: handshake start", "engineio: handshake end"
		opened, closed = "engineio: session open", "engineio: session close"
	)
	type held struct {
		name   string
		option func(o *Options, code func())
		record string
	}
	for _, c := range []held{
		{name: "RequestChecker", option: func(o *Options, code func()) {
			o.Engine.RequestChecker = func(*http.Request) (http.Header, error) { code(); return nil, nil }
		}},
		{name: "ConnInitor", option: func(o *Options, code func()) {
			o.Engine.ConnInitor = func(*http.Request, engineio.Conn) { code() }
		}},
		{name: "HandshakeStart", option: func(o *Options, code func()) {
			o.Engine.Hooks = &engineio.Hooks{HandshakeStart: func(ctx context.Context, _ *http.Request) context.Context { code(); return ctx }}
		}},
		{name: "record of the start", record: started},
		{name: "record of the start, with hooks", record: started, option: func(o *Options, _ func()) {
			o.Engine.Hooks = &engineio.Hooks{}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHold(t)
			defer h.open()
			var returned atomic.Bool
			code := func() { _ = h.run(bg, nil); returned.Store(true) }
			log := onRecord{sink: newSink(logger.LevelTrace), message: c.record, code: code}
			opts := Options{Logger: slog.New(log)}
			if c.option != nil {
				c.option(&opts, code)
			}
			f := start(t, opts)
			answered := make(chan struct{})
			go func() {
				defer close(answered)
				f.handshake("?EIO=4&transport=polling")
			}()
			t.Cleanup(func() { <-answered }) // the helper writes to the output of the test
			receive(t, h.entered)
			count := func(message string) int { return len(log.find(message)) }

			late, cancel := context.WithCancel(bg)
			cancel()
			require.NoError(t, f.srv.Shutdown(late), "a ctx that has ended")
			require.ErrorIs(t, shutdownWithin(f.srv, hookWait), context.DeadlineExceeded, "the handshake goes on")
			result := make(chan error, 1)
			go func() { result <- f.srv.Shutdown(bg) }()
			require.ErrorIs(t, shutdownWithin(f.srv, hookWait), context.DeadlineExceeded, "the handshake goes on")
			require.Empty(t, result)
			h.open()
			require.NoError(t, receive(t, result))

			// The handshake was not refused, so it has opened a session, which the server has closed.
			at := []int{count(started), count(ended), count(opened), count(closed)}
			require.True(t, returned.Load(), "the code has returned")
			require.Equal(t, []int{1, 1, 1, 1}, at, "start, end, open and close at the return of Shutdown")
			require.Len(t, log.find(ended, "result", engineio.HandshakeResultOK), 1)
			require.Len(t, log.find(closed, "reason", string(engineio.CloseServerShuttingDown)), 1)
			receive(t, answered)
			require.Zero(t, f.srv.Count())
			require.Equal(t, at, []int{count(started), count(ended), count(opened), count(closed)}, "nothing follows")
		})
	}

	// Shutdown waits for the function that calls it, so it returns when its ctx ends. It hangs
	// nothing: a later call returns nil.
	t.Run("called by the code", func(t *testing.T) {
		for _, where := range []string{"HandshakeStart", "RequestChecker", "ConnInitor", "SessionClose", "record of the close"} {
			t.Run(where, func(t *testing.T) {
				var srv atomic.Pointer[Server]
				var once sync.Once
				results := make(chan error, 1)
				code := func() { once.Do(func() { results <- shutdownWithin(srv.Load(), hookWait) }) }
				log := onRecord{sink: newSink(slog.LevelDebug), code: code}
				opts := Options{}
				switch where {
				case "HandshakeStart":
					opts.Engine.Hooks = &engineio.Hooks{HandshakeStart: func(ctx context.Context, _ *http.Request) context.Context { code(); return ctx }}
				case "RequestChecker":
					opts.Engine.RequestChecker = func(*http.Request) (http.Header, error) { code(); return nil, nil }
				case "ConnInitor":
					opts.Engine.ConnInitor = func(*http.Request, engineio.Conn) { code() }
				case "SessionClose":
					opts.Engine.Hooks = &engineio.Hooks{
						SessionClose: func(context.Context, engineio.SessionInfo, engineio.CloseReason, error, time.Duration) { code() },
					}
				default:
					log.message = closed
				}
				opts.Logger = slog.New(log)
				f := start(t, opts)
				srv.Store(f.srv)
				answered := make(chan struct{})
				go func() {
					defer close(answered)
					f.handshake("?EIO=4&transport=polling") // its session ends with the server at the latest
				}()
				t.Cleanup(func() { <-answered }) // the helper writes to the output of the test
				receive(t, answered)
				if where == "SessionClose" || where == "record of the close" {
					require.NoError(t, shutdownWithin(f.srv, waitFor))
				}
				require.ErrorIs(t, receive(t, results), context.DeadlineExceeded)
				require.NoError(t, f.shutdown())
			})
		}
	})

	// Shutdown has begun and has not closed the Engine.IO server yet, which it does on another
	// goroutine: the server refuses a handshake all the same.
	t.Run("refused before the engine is closed", func(t *testing.T) {
		srv, err := NewServer(Options{})
		require.NoError(t, err)
		srv.mu.Lock()
		srv.closing = true
		close(srv.idle)
		srv.mu.Unlock()
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/socket.io/?EIO=4&transport=polling", nil))
		require.Equal(t, http.StatusServiceUnavailable, rec.Code)
		require.Zero(t, srv.Count())
		require.NoError(t, srv.Shutdown(bg))
	})

	// A handshake that comes after Shutdown began is refused. It is not in the count, however long
	// its hooks, its records and its RequestChecker take: a crowd of clients that connect again
	// cannot hold Shutdown.
	t.Run("refused", func(t *testing.T) {
		for _, where := range []string{"HandshakeStart", "record of the start", "record of the end"} {
			t.Run(where, func(t *testing.T) {
				h := newHold(t)
				defer h.open()
				code := func() { _ = h.run(bg, nil) }
				log := onRecord{sink: newSink(logger.LevelTrace), code: code}
				opts := Options{}
				switch where {
				case "HandshakeStart":
					opts.Engine.Hooks = &engineio.Hooks{HandshakeStart: func(ctx context.Context, _ *http.Request) context.Context { code(); return ctx }}
				case "record of the start":
					log.message = "engineio: handshake start"
				case "record of the end":
					log.message = "engineio: handshake end"
				}
				opts.Logger = slog.New(log)
				f := start(t, opts)
				require.NoError(t, f.srv.Shutdown(bg))
				answered := make(chan int, 1)
				go func() {
					w := httptest.NewRecorder()
					f.srv.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/socket.io/?EIO=4&transport=polling", nil))
					answered <- w.Code
				}()
				receive(t, h.entered)
				require.NoError(t, f.shutdown(), "while its hook or record runs")
				h.open()
				require.Equal(t, http.StatusServiceUnavailable, receive(t, answered))
				require.Len(t, log.find("engineio: handshake end", "result", engineio.HandshakeResultClosed), 1)
			})
		}
	})
}

// TestShutdownClosesAdaptersLast: Shutdown closes the adapters after the wait for the handshakes
// and sessions of Engine.IO, so the code of the application that runs in a handshake finds its
// adapter open.
func TestShutdownClosesAdaptersLast(t *testing.T) {
	h := newHold(t)
	defer h.open()
	var returned atomic.Bool
	closed := make(chan bool, 1) // whether the RequestChecker had returned
	a := &watchedAdapter{closing: func() error { closed <- returned.Load(); return nil }}
	opts := Options{Adapter: a.factory}
	opts.Engine.RequestChecker = func(*http.Request) (http.Header, error) {
		_ = h.run(bg, nil)
		returned.Store(true)
		return nil, nil
	}
	f := start(t, opts)
	f.namespace("/")
	answered := make(chan struct{})
	go func() {
		defer close(answered)
		f.handshake("?EIO=4&transport=polling")
	}()
	t.Cleanup(func() { <-answered }) // the helper writes to the output of the test
	receive(t, h.entered)

	result := make(chan error, 1)
	go func() { result <- f.srv.Shutdown(bg) }()
	// Every earlier wait of this Shutdown ends at once: it has come to the handshake.
	f.waitStack("[select", "v2.(*Server).Shutdown(", "v2.wait(")
	require.Empty(t, closed, "the adapter is closed while a handshake runs")
	h.open()
	require.NoError(t, receive(t, result))
	require.True(t, receive(t, closed), "the adapter was closed before the RequestChecker returned")
}

// TestShutdownWaitsAfterPanic: a RequestChecker that panics ends its handshake, whose HandshakeEnd
// hook and record run while the panic unwinds the request. Shutdown waits for them like for those
// of every handshake that the server did not refuse.
func TestShutdownWaitsAfterPanic(t *testing.T) {
	for _, where := range []string{"HandshakeEnd", "record of the end"} {
		t.Run(where, func(t *testing.T) {
			h := newHold(t)
			defer h.open()
			code := func() { _ = h.run(bg, nil) }
			log := onRecord{sink: newSink(logger.LevelTrace), code: code}
			opts := Options{}
			opts.Engine.RequestChecker = func(*http.Request) (http.Header, error) { panic(http.ErrAbortHandler) }
			if where == "HandshakeEnd" {
				opts.Engine.Hooks = &engineio.Hooks{
					HandshakeEnd: func(context.Context, engineio.SessionInfo, engineio.HandshakeResult) { code() },
				}
			} else {
				log.message = "engineio: handshake end"
			}
			opts.Logger = slog.New(log)
			f := start(t, opts)
			answered := make(chan struct{})
			go func() {
				defer close(answered)
				f.handshake("?EIO=4&transport=polling")
			}()
			t.Cleanup(func() { <-answered }) // the helper writes to the output of the test
			receive(t, h.entered)

			require.ErrorIs(t, shutdownWithin(f.srv, hookWait), context.DeadlineExceeded, "the end of the handshake goes on")
			result := make(chan error, 1)
			go func() { result <- f.srv.Shutdown(bg) }()
			h.open()
			require.NoError(t, receive(t, result))
			require.Len(t, log.find("engineio: handshake end"), 1)
			require.Zero(t, f.srv.Count())
		})
	}
}

// TestShutdownLateSession: two sessions that Engine.IO has opened and the server has not accepted
// before its end. accept gets the first one and closes it, the close of the Engine.IO server finds
// the other one in its buffer. Shutdown waits for the hook and the record of the close of both, with
// and without Options.Engine.Hooks, and Close for those of the one that it closes itself.
func TestShutdownLateSession(t *testing.T) {
	for _, where := range []string{"SessionClose hook", "log handler"} {
		// late returns a server with the two sessions, of which the first one is in its close.
		late := func(t *testing.T, code func()) *Server {
			var opts Options
			log := &records{}
			opts.Logger = slog.New(log)
			if where == "log handler" {
				log.watch("engineio: session close", code)
			} else {
				opts.Engine.Hooks = &engineio.Hooks{
					SessionClose: func(context.Context, engineio.SessionInfo, engineio.CloseReason, error, time.Duration) { code() },
				}
			}
			srv, err := NewServer(opts)
			require.NoError(t, err)
			srv.mu.Lock()
			srv.closing = true
			close(srv.idle)
			srv.mu.Unlock()
			for range 2 { // past the 503 of Server.ServeHTTP
				rec := httptest.NewRecorder()
				srv.engine.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/socket.io/?EIO=4&transport=polling", nil))
				require.Equal(t, http.StatusOK, rec.Code)
				synctest.Wait()
			}
			return srv
		}
		// The goroutine that the code ended removes its session after the report of the close.
		noSession := func(srv *Server) func() bool { return func() bool { return srv.Count() == 0 } }
		bubble := func(name string, test func(t *testing.T)) {
			t.Run(where+" "+name, func(t *testing.T) { synctest.Test(t, test) })
		}
		bubble("blocks Shutdown", func(t *testing.T) {
			var running atomic.Int32
			blocked := make(chan struct{})
			srv := late(t, func() { running.Add(1); <-blocked })
			require.EqualValues(t, 1, running.Load())
			ctx, cancel := context.WithTimeout(bg, time.Second)
			defer cancel()
			began := time.Now()
			require.ErrorIs(t, srv.Shutdown(ctx), context.DeadlineExceeded)
			require.Equal(t, time.Second, time.Since(began))
			require.EqualValues(t, 2, running.Load())
			ended, cancel := context.WithCancel(bg)
			cancel()
			require.NoError(t, srv.Shutdown(ended), "a ctx that has ended")
			close(blocked)
			require.NoError(t, srv.Shutdown(bg))
		})
		bubble("blocks Close", func(t *testing.T) {
			var running atomic.Int32
			blocked := make(chan struct{})
			srv := late(t, func() { running.Add(1); <-blocked })
			done := make(chan error, 1)
			go func() { done <- srv.Close() }()
			synctest.Wait()
			require.EqualValues(t, 2, running.Load())
			require.Empty(t, done, "Close waits for the session that it closes")
			close(blocked)
			require.NoError(t, <-done)
		})
		bubble("exits", func(t *testing.T) {
			srv := late(t, runtime.Goexit)
			require.NoError(t, srv.Shutdown(bg))
			require.NoError(t, srv.Close())
			require.Eventually(t, noSession(srv), waitFor, time.Millisecond)
		})
		bubble("exits in Close", func(t *testing.T) {
			srv := late(t, runtime.Goexit)
			require.NoError(t, srv.Close())
			require.Eventually(t, noSession(srv), waitFor, time.Millisecond)
			require.NoError(t, srv.Shutdown(bg))
		})
	}
}
