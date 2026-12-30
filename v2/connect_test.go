package socketio

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
)

// The ends of a CONNECT task that a test starts itself.
const (
	leftFirst     = "client namespace disconnect"
	deadlineError = `{"message":"context deadline exceeded"}`
	closedError   = `{"message":"socketio: socket closed"}`
	refusedError  = `{"message":"too many concurrent connects"}`
)

// hold is a callback that waits for the test, whatever its context does.
type hold struct {
	t       testing.TB
	entered chan *Socket
	pass    chan error // the result of one waiting callback; closed, all return nil
	open    func()
}

func newHold(t testing.TB) *hold {
	h := &hold{t: t, entered: make(chan *Socket, 256), pass: make(chan error)}
	h.open = sync.OnceFunc(func() { close(h.pass) })
	t.Cleanup(h.open)
	return h
}

func (h *hold) run(_ context.Context, s *Socket) error {
	h.entered <- s
	return <-h.pass
}

func (h *hold) middleware(ctx context.Context, s *Socket, _ json.RawMessage) error {
	return h.run(ctx, s)
}

// next returns the socket of the next callback that waits.
func (h *hold) next() *Socket {
	h.t.Helper()
	return receive(h.t, h.entered)
}

// nextOr returns the socket of the next callback that waits, or the next packet for p when
// that comes first. A task whose deadline has passed before a callback other than its first
// middleware starts answers the client and does not call it, so a test that needs the
// callback to run at the deadline cannot wait for it alone. After a packet the caller
// repeats its case with a longer ConnectTimeout (atDeadline).
func (h *hold) nextOr(p *peer) (*Socket, string) {
	h.t.Helper()
	select {
	case s := <-h.entered:
		return s, ""
	default:
	}
	select {
	case s := <-h.entered:
		return s, ""
	case pkt, ok := <-p.packets:
		return nil, p.text(pkt, ok)
	case <-time.After(waitFor):
		h.t.Fatal("no callback and no packet")
		return nil, ""
	}
}

// atDeadline runs a case that needs an order which only the deadline of a task decides: the
// deadline has to pass after a step of the test or of the task and not before it. run sees
// which came first and reports false for the wrong order. The case then starts again with
// twice the ConnectTimeout, so a stall of the machine costs an attempt and no failure. Each
// attempt is a subtest, whose server and clients are gone before the next one starts. Code
// that never gives the order fails here. An attempt stays below the time that the helpers wait.
func atDeadline(t *testing.T, timeout time.Duration, run func(t *testing.T, timeout time.Duration) bool) {
	t.Helper()
	for done := false; !done; timeout *= 2 {
		require.Less(t, timeout, waitFor, "the deadline came first in every attempt")
		if !t.Run(timeout.String(), func(t *testing.T) { done = run(t, timeout) }) {
			t.FailNow()
		}
	}
}

// blocked returns how many callbacks of h wait, once these are all the CONNECT tasks of ses
// that still run. The caller has read the answer of every task, so that each has ended, and
// takes nothing from h meanwhile: a task then either waits in h or returns without having
// called it, the number of tasks only falls and the number of waiting callbacks only grows,
// and they are equal only at their final value.
func (f *fixture) blocked(ses *session, h *hold) int {
	f.t.Helper()
	n := 0
	require.Eventually(f.t, func() bool {
		ses.mu.Lock()
		defer ses.mu.Unlock()
		n = len(h.entered)
		return len(ses.tasks) == n
	}, waitFor, time.Millisecond)
	return n
}

// stallWriter makes the writer of the gated server wait in the write of a message that w
// sends, and returns the function that lets it go on. Until then the writer does not end a
// session that drains, so what the test does to the draining session comes first.
func (f *fixture) stallWriter(g *gate, w *Socket) (reopen func()) {
	f.t.Helper()
	f.queued(w.ses, 0)
	reopen = g.shut()
	f.t.Cleanup(reopen)
	require.NoError(f.t, w.SendPacket(bg, event(`["last"]`)))
	f.writing(w.ses, 0)
	return reopen
}

// beginDrain puts ses into the state in which session.drain leaves it, except that the sockets
// have not ended: the reason is recorded, the session drains and the queue takes nothing.
func beginDrain(ses *session, reason string) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.settle(reason)
	ses.state = sessionDraining
	ses.out.seal()
	ses.out.finish()
}

// let lets one waiting callback return err.
func (h *hold) let(err error) {
	h.t.Helper()
	select {
	case h.pass <- err:
	case <-time.After(waitFor):
		h.t.Fatal("no callback waits")
	}
}

// ends collects the calls of OnDisconnect.
type ends chan string

func (e ends) run(_ context.Context, s *Socket, reason string) {
	e <- s.nsp.name + " " + reason
}

func (f *fixture) use(n *Namespace, ms ...Middleware) {
	f.t.Helper()
	for _, m := range ms {
		require.NoError(f.t, n.Use(m))
	}
}

func (f *fixture) onConnect(n *Namespace, h func(context.Context, *Socket) error) {
	f.t.Helper()
	require.NoError(f.t, n.OnConnect(h))
}

func (f *fixture) onDisconnect(n *Namespace) ends {
	f.t.Helper()
	e := make(ends, 256)
	require.NoError(f.t, n.OnDisconnect(e.run))
	return e
}

// slots waits until n CONNECT tasks hold a slot of ses and m CONNECTs wait.
func (f *fixture) slots(ses *session, n, m int) {
	f.t.Helper()
	require.Eventually(f.t, func() bool {
		ses.mu.Lock()
		defer ses.mu.Unlock()
		return len(ses.tasks) == n && len(ses.waiting) == m
	}, waitFor, time.Millisecond)
}

// settled waits until ses has no CONNECT task and requires that everything the tasks have
// reserved was returned once.
func (f *fixture) settled(ses *session) {
	f.t.Helper()
	f.slots(ses, 0, 0)
	ses.mu.Lock()
	defer ses.mu.Unlock()
	require.Zero(f.t, ses.authBytes, "auth bytes")
	ses.out.mu.Lock()
	defer ses.out.mu.Unlock()
	require.Zero(f.t, ses.out.kept, "reserved groups")
	size := 0
	for _, g := range ses.out.groups {
		size += g.size
	}
	if len(ses.out.groups) == ses.out.count { // else the writer has some of them
		require.Equal(f.t, size, ses.out.bytes, "bytes")
	}
}

// opened waits for the session of a client that has not connected to a namespace.
func (f *fixture) opened(p *peer) *session {
	f.t.Helper()
	require.Eventually(f.t, func() bool {
		f.srv.mu.Lock()
		defer f.srv.mu.Unlock()
		for ses := range f.srv.sessions {
			if ses.conn.ID() == p.conn.ID() {
				return true
			}
		}
		return false
	}, waitFor, time.Millisecond)
	return f.session(p.conn.ID())
}

// none requires that OnDisconnect was not called again. The callers wait for the end of the
// tasks and the workers before.
func (e ends) none(t testing.TB) {
	t.Helper()
	select {
	case got := <-e:
		t.Fatalf("OnDisconnect was called with %q", got)
	default:
	}
}

// socketOf returns the socket of a namespace of ses, whose ID is id.
func (f *fixture) socketOf(ses *session, nsp string, id SocketID) *Socket {
	f.t.Helper()
	s := f.socket(ses, nsp)
	require.Equal(f.t, id, s.ID())
	return s
}

// idle waits until no callback of the application runs.
func (f *fixture) idle() {
	f.t.Helper()
	receive(f.t, f.srv.userCode.returned())
	receive(f.t, f.srv.logging.returned())
}

// holdsNothing requires that s keeps no packet behind its CONNECT ack.
func (f *fixture) holdsNothing(s *Socket) {
	f.t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	require.Empty(f.t, s.held)
}

// waited waits until Shutdown waits for the callbacks.
func (f *fixture) waited() {
	f.t.Helper()
	require.Eventually(f.t, func() bool {
		f.srv.userCode.mu.Lock()
		defer f.srv.userCode.mu.Unlock()
		return f.srv.userCode.none != nil
	}, waitFor, time.Millisecond)
}

func TestConnect(t *testing.T) {
	t.Run("order", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			f := start(t, Options{})
			n := f.namespace("/")
			var calls []string
			var first *Socket
			call := func(name string, ctx context.Context, s *Socket) {
				if first == nil {
					first = s
				}
				_, bounded := ctx.Deadline()
				calls = append(calls, fmt.Sprintf("%s same=%t connected=%t rooms=%d bounded=%t value=%v",
					name, s == first, s.Connected(), len(n.adapter.SocketRooms(s.ID())), bounded, s.Context().Err()))
			}
			for _, name := range []string{"one", "two"} {
				f.use(n, func(ctx context.Context, s *Socket, auth json.RawMessage) error {
					call(name+" "+string(auth), ctx, s)
					return nil
				})
			}
			var during context.Context
			f.onConnect(n, func(ctx context.Context, s *Socket) error {
				call("OnConnect", ctx, s)
				during = ctx
				return nil
			})
			ended := make(chan struct{})
			require.NoError(t, n.OnDisconnect(func(ctx context.Context, s *Socket, reason string) {
				call("OnDisconnect "+reason, ctx, s)
				close(ended)
			}))
			p := f.dial(tr)
			p.send(`0{"a":1}`)
			id := ackedID(t, "0", p.next())
			s := f.socket(f.opened(p), "/")
			require.Same(t, first, s)
			require.Equal(t, id, s.ID())
			require.Equal(t, `{"a":1}`, string(s.auth))
			require.Equal(t, []Room{id}, n.adapter.SocketRooms(id))
			receive(t, during.Done())
			require.True(t, s.Connected(), "the context of the socket outlives that of OnConnect")
			f.settled(s.ses)
			p.send("1")
			receive(t, ended)
			require.Equal(t, []string{
				`one {"a":1} same=true connected=true rooms=0 bounded=true value=<nil>`,
				`two {"a":1} same=true connected=true rooms=0 bounded=true value=<nil>`,
				`OnConnect same=true connected=true rooms=1 bounded=true value=<nil>`,
				`OnDisconnect client namespace disconnect same=true connected=false rooms=0 bounded=false value=context canceled`,
			}, calls)
			require.Empty(t, f.log.all())
		})
	})

	t.Run("Auth", func(t *testing.T) {
		type credentials struct{ Token string }
		f := start(t, Options{})
		n := f.namespace("/")
		f.use(n, Auth(func(_ context.Context, _ *Socket, c credentials) error {
			if c.Token != "secret" {
				return fmt.Errorf("token %q", c.Token)
			}
			return nil
		}))
		p := f.dial(nil)
		for send, want := range map[string]string{
			`0`:                 `4{"message":"token \"\""}`,
			`0{}`:               `4{"message":"token \"\""}`,
			`0{"token":"no"}`:   `4{"message":"token \"no\""}`,
			`0{"token":["no"]}`: `4{"message":"invalid credentials"}`,
		} {
			p.send(send)
			require.Equal(t, want, p.next(), send)
		}
		p.send(`0{"token":"secret"}`)
		ackedID(t, "0", p.next())
		require.Nil(t, Auth[credentials](nil))
	})

	t.Run("rejection", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			f := start(t, Options{})
			var later atomic.Int32
			reject := errors.New("rejected")
			n := f.namespace("/")
			f.use(n, func(context.Context, *Socket, json.RawMessage) error { return reject },
				func(context.Context, *Socket, json.RawMessage) error { later.Add(1); return nil })
			f.onConnect(n, func(context.Context, *Socket) error { later.Add(1); return nil })
			b := f.namespace("/b")
			sockets := make(chan *Socket, 256)
			f.onConnect(b, func(_ context.Context, s *Socket) error { sockets <- s; return reject })
			left, bLeft := f.onDisconnect(n), f.onDisconnect(b)
			p := f.dial(tr)
			// A CONNECT on reading the CONNECT_ERROR is accepted, many times on one session.
			for range 50 {
				p.send("0")
				require.Equal(t, `4{"message":"rejected"}`, p.next())
				p.send("0/b,")
				require.Equal(t, `4/b,{"message":"rejected"}`, p.next())
				s := receive(t, sockets)
				require.False(t, s.Connected())
				require.Nil(t, b.adapter.SocketRooms(s.ID()))
			}
			f.idle()
			require.Zero(t, later.Load(), "callbacks after the one that rejected")
			left.none(t)
			bLeft.none(t)
			f.settled(f.opened(p))
			require.Empty(t, f.log.all())
		})
	})

	// The answer fits in what the task has reserved, here the whole budget.
	t.Run("long rejection", func(t *testing.T) {
		for name, text := range map[string]string{
			"escaped":       strings.Repeat("<", 10<<10),
			"3-byte runes":  strings.Repeat("日", 10<<10),
			"control":       strings.Repeat("\x01", 10<<10),
			"not UTF-8":     strings.Repeat("\xff", 10<<10),
			"continuations": "a" + strings.Repeat("a\x80", 10<<10),
		} {
			t.Run(name, func(t *testing.T) {
				nsp := "/" + strings.Repeat("n", 100)
				f := start(t, Options{OutboundQueueBytes: controlBytes + len(nsp), OutboundQueueGroups: 1})
				f.use(f.namespace(nsp), func(context.Context, *Socket, json.RawMessage) error { return errors.New(text) })
				p := f.dial(nil)
				p.send("0" + nsp + ",")
				got := p.next()
				require.LessOrEqual(t, len(got), controlBytes+len(nsp))
				data, ok := strings.CutPrefix(got, "4"+nsp+",")
				require.True(t, ok, got)
				require.True(t, utf8.ValidString(data))
				var body struct{ Message string }
				require.NoError(t, json.Unmarshal([]byte(data), &body))
				require.True(t, strings.HasPrefix(strings.ToValidUTF8(text, "\uFFFD"), body.Message))
				if len(strings.ToValidUTF8(text, "\uFFFD")) > 1<<10 {
					require.Greater(t, len(body.Message), 1<<10-utf8.UTFMax, "cut to 1 KiB")
				}
				require.LessOrEqual(t, len(body.Message), 1<<10)
			})
		}
	})

	t.Run("registration", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		connect := func(context.Context, *Socket) error { return nil }
		disconnect := func(context.Context, *Socket, string) {}
		accept := func(context.Context, *Socket, json.RawMessage) error { return nil }
		require.ErrorIs(t, n.Use(nil), errNilCallback)
		require.ErrorIs(t, n.OnConnect(nil), errNilCallback)
		require.ErrorIs(t, n.OnDisconnect(nil), errNilCallback)
		for range 2 {
			require.NoError(t, n.Use(accept))
		}
		require.NoError(t, n.OnConnect(connect))
		require.NoError(t, n.OnDisconnect(disconnect))
		require.ErrorIs(t, n.OnConnect(connect), errAlreadyRegistered)
		require.ErrorIs(t, n.OnDisconnect(disconnect), errAlreadyRegistered)
		other := f.namespace("/b")
		require.NoError(t, f.srv.Close())
		for name, n := range map[string]*Namespace{"closed": other, "nil": nil, "zero": {}} {
			require.ErrorIs(t, n.Use(accept), ErrNamespaceClosed, name)
			require.ErrorIs(t, n.OnConnect(connect), ErrNamespaceClosed, name)
			require.ErrorIs(t, n.OnDisconnect(disconnect), ErrNamespaceClosed, name)
		}
	})

	// A socket has the callbacks that were registered when its task started.
	t.Run("registration on a live namespace", func(t *testing.T) {
		f := start(t, Options{ConnectTimeout: time.Hour})
		n := f.namespace("/")
		h := newHold(t)
		f.use(n, h.middleware)
		p := f.dial(nil)
		p.send("0")
		h.next()
		var late atomic.Int32
		f.use(n, func(context.Context, *Socket, json.RawMessage) error { late.Add(1); return nil })
		f.onConnect(n, func(context.Context, *Socket) error { late.Add(1); return nil })
		left := f.onDisconnect(n)
		h.open()
		ackedID(t, "0", p.next())
		p.send("1")
		p.send("0/none,") // answered after the DISCONNECT was handled
		require.Contains(t, p.next(), "Invalid namespace")
		f.idle()
		require.Zero(t, late.Load())
		left.none(t)
		f.connect(p, "/")
		require.EqualValues(t, 2, late.Load())
		p.send("1")
		require.Equal(t, "/ client namespace disconnect", receive(t, left))
	})

	// A callback that ends its goroutine rejects the client and frees its slot.
	t.Run("Goexit", func(t *testing.T) {
		f := start(t, Options{MaxConcurrentConnects: 1})
		exit := errors.New("exit")
		var calls atomic.Int32
		n, b := f.namespace("/"), f.namespace("/b")
		f.use(n, func(context.Context, *Socket, json.RawMessage) error {
			if calls.Add(1) == 1 {
				runtime.Goexit()
			}
			return nil
		})
		f.onConnect(b, func(context.Context, *Socket) error { runtime.Goexit(); return exit })
		left := f.onDisconnect(b)
		p := f.dial(nil)
		p.send("0")
		require.Equal(t, `4{"message":"`+errCallbackExited.Error()+`"}`, p.next())
		p.send("0/b,")
		require.Equal(t, `4/b,{"message":"`+errCallbackExited.Error()+`"}`, p.next())
		f.connect(p, "/")
		f.idle()
		left.none(t)
	})
}

func TestConnectTask(t *testing.T) {
	// The deadline answers the client while the callback still runs, and its later return
	// sends nothing. The namespace is free from then on: a new CONNECT is answered beside
	// the callback of the old one.
	t.Run("deadline", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			for _, in := range []string{"middleware", "OnConnect"} {
				// run reports false when a deadline was before the step that the case needs
				// first: the start of the callback that blocks, or the answer of the second task.
				run := func(t *testing.T, timeout time.Duration) bool {
					f := start(t, Options{ConnectTimeout: timeout})
					n := f.namespace("/")
					h := newHold(t)
					var calls, later atomic.Int32
					first := func(ctx context.Context, s *Socket) error {
						if calls.Add(1) > 1 {
							return nil
						}
						return h.run(ctx, s)
					}
					if in == "middleware" {
						f.use(n, func(ctx context.Context, s *Socket, _ json.RawMessage) error { return first(ctx, s) })
						f.onConnect(n, func(context.Context, *Socket) error { later.Add(1); return nil })
					} else {
						f.onConnect(n, first)
					}
					p := f.dial(tr)
					begin := time.Now()
					p.send("0")
					old, got := h.nextOr(p)
					if old == nil {
						require.Equal(t, "4"+deadlineError, got)
						return false
					}
					require.Equal(t, "4"+deadlineError, p.next())
					require.GreaterOrEqual(t, time.Since(begin), timeout)
					f.endedFor(old, "connect timeout")
					ses := f.opened(p)
					f.slots(ses, 1, 0)

					p.send("0")
					if got = p.next(); got == "4"+deadlineError {
						h.open()
						return false
					}
					ackedID(t, "0", got)
					s := f.socket(ses, "/")
					require.NotSame(t, old, s)
					f.slots(ses, 1, 0) // that of the callback that still runs
					before := later.Load()
					h.let(nil)
					f.settled(ses)
					if in == "middleware" {
						require.EqualValues(t, 1, before, "OnConnect of the second task")
						require.Equal(t, before, later.Load(), "OnConnect of the task that has ended")
					}
					require.NoError(t, s.SendPacket(bg, event(`["next"]`)))
					require.Equal(t, `2["next"]`, p.next(), "the late return was answered")
					return true
				}
				t.Run(in, func(t *testing.T) {
					atDeadline(t, 50*time.Millisecond, run)
				})
			}
		})
	})

	// A callback that returns because of its deadline does not win against it.
	t.Run("return at the deadline", func(t *testing.T) {
		// run returns how often the OnConnect that returns nil has started. The deadline can
		// be before it, every time on a machine that is slow enough.
		run := func(t *testing.T, timeout time.Duration) int32 {
			f := start(t, Options{ConnectTimeout: timeout})
			n, b, c := f.namespace("/"), f.namespace("/b"), f.namespace("/c")
			var opened atomic.Int32
			f.use(n, func(ctx context.Context, _ *Socket, _ json.RawMessage) error { <-ctx.Done(); return nil })
			f.onConnect(b, func(ctx context.Context, _ *Socket) error { opened.Add(1); <-ctx.Done(); return nil })
			f.onConnect(c, func(ctx context.Context, _ *Socket) error { <-ctx.Done(); return ctx.Err() })
			left, cLeft := f.onDisconnect(b), f.onDisconnect(c)
			p := f.dial(nil)
			ses := f.opened(p)
			for range 50 {
				for _, prefix := range []string{"", "/c,", "/b,"} {
					p.send("0" + prefix)
					require.Equal(t, "4"+prefix+deadlineError, p.next())
					// The task keeps its slot after the answer. A CONNECT that had to wait for
					// one would close the session after the same few milliseconds.
					f.slots(ses, 0, 0)
				}
			}
			f.idle()
			for range opened.Load() {
				require.Equal(t, "/b connect timeout", receive(t, left))
			}
			left.none(t)
			cLeft.none(t) // its OnConnect returned an error
			return opened.Load()
		}
		atDeadline(t, 5*time.Millisecond, func(t *testing.T, timeout time.Duration) bool { return run(t, timeout) > 0 })
	})

	// One ConnectTimeout, which starts with the task and not with the arrival of its CONNECT,
	// bounds the middleware and OnConnect together. Their context has the values of
	// Socket.Context.
	t.Run("context", func(t *testing.T) {
		const timeout = time.Hour
		f := start(t, Options{MaxConcurrentConnects: 1, ConnectTimeout: timeout}, func(h http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				h.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), contextKey{}, "value")))
			})
		})
		h := newHold(t)
		f.use(f.namespace("/"), h.middleware)
		b := f.namespace("/b")
		contexts := make(chan context.Context, 3)
		note := func(ctx context.Context, _ *Socket, _ json.RawMessage) error { contexts <- ctx; return nil }
		f.use(b, note, note)
		f.onConnect(b, func(ctx context.Context, s *Socket) error { return note(ctx, s, nil) })
		p := f.dial(nil)
		p.send("0")
		s := h.next()
		p.send("0/b,")
		f.slots(s.ses, 1, 1)
		freed := time.Now()
		h.let(nil)
		var first time.Time
		for i := range 3 {
			ctx := receive(t, contexts)
			require.Equal(t, "value", ctx.Value(contextKey{}))
			deadline, ok := ctx.Deadline()
			require.True(t, ok)
			if i == 0 {
				first = deadline
			}
			require.Equal(t, first, deadline, "callback %d", i)
		}
		require.False(t, first.Before(freed.Add(timeout)), "the wait for the slot counts")
	})

	// An OnDisconnect that the task runs holds the slot, as every callback of the task does.
	t.Run("slot during OnDisconnect", func(t *testing.T) {
		f := start(t, Options{ConnectTimeout: time.Hour})
		n := f.namespace("/")
		h := newHold(t)
		f.onConnect(n, h.run)
		slots, stacks := make(chan int, 1), make(chan string, 1)
		require.NoError(t, n.OnDisconnect(func(_ context.Context, s *Socket, _ string) {
			s.ses.mu.Lock()
			slots <- len(s.ses.tasks)
			s.ses.mu.Unlock()
			stack := make([]byte, 1<<16)
			stacks <- string(stack[:runtime.Stack(stack, false)])
		}))
		p := f.dial(nil)
		p.send("0")
		s := h.next()
		p.send("1")
		f.endedFor(s, leftFirst)
		h.let(nil)
		require.Equal(t, 1, receive(t, slots))
		require.Contains(t, receive(t, stacks), "(*Socket).connect(", "the task waits for it")
		f.settled(s.ses)
	})

	// The release and the CONNECT_ERROR are one step: while the CONNECT_ERROR waits for the
	// lock of the queue, no other goroutine sees the session.
	t.Run("one step", func(t *testing.T) {
		f := start(t, Options{ConnectTimeout: time.Hour})
		n := f.namespace("/")
		h := newHold(t)
		f.use(n, h.middleware)
		p := f.dial(nil)
		p.send("0")
		s := h.next()
		unlock := f.lock(&s.ses.out.mu)
		h.let(errors.New("rejected"))
		f.waitStack("(*outbound).settle(")
		free := s.ses.mu.TryLock()
		if free {
			s.ses.mu.Unlock()
		}
		unlock()
		require.Equal(t, `4{"message":"rejected"}`, p.next())
		require.False(t, free, "the session was free between the release and the CONNECT_ERROR")
	})

	// Error is code of the application and runs under no lock.
	t.Run("text of an error", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		f.use(n, func(_ context.Context, s *Socket, _ json.RawMessage) error {
			return textError(func() string {
				_ = s.Disconnect()
				return fmt.Sprint("connected: ", s.Connected(), " ", f.srv.Close())
			})
		})
		p := f.dial(nil)
		p.send("0")
		require.Equal(t, "closed", p.next(), "the server was closed before the answer")
	})
}

type textError func() string

func (e textError) Error() string { return e() }

// brokenAdapter panics in one method, with a lock of its own held.
type brokenAdapter struct {
	Adapter
	method string
	mu     sync.Mutex
}

func (a *brokenAdapter) call(method string) {
	a.mu.Lock()
	if method == a.method {
		panic("the adapter failed in " + method)
	}
	a.mu.Unlock()
}

func (a *brokenAdapter) AddAll(sid SocketID, rooms []Room) {
	a.call("AddAll")
	a.Adapter.AddAll(sid, rooms)
}

func (a *brokenAdapter) DelAll(sid SocketID) {
	a.call("DelAll")
	a.Adapter.DelAll(sid)
}

// panicCase selects what the process that TestConnectPanic starts does.
const panicCase = "SOCKETIO_TEST_CONNECT_PANIC"

// TestConnectPanic: a panic of the application or of its adapter in a CONNECT task ends the
// process with that panic, whatever lock is held. Each case runs in a process of its own.
func TestConnectPanic(t *testing.T) {
	cases := map[string]struct {
		method     string // of the adapter
		middleware func(ctx context.Context) error
		message    string
	}{
		"AddAll":                 {"AddAll", func(context.Context) error { return nil }, "the adapter failed in AddAll"},
		"AddAll of no callback":  {"AddAll", nil, "the adapter failed in AddAll"},
		"DelAll":                 {"DelAll", func(context.Context) error { return nil }, "the adapter failed in DelAll"},
		"DelAll at the deadline": {"DelAll", func(context.Context) error { return nil }, "the adapter failed in DelAll"},
		"middleware":             {"", func(context.Context) error { panic("the middleware failed") }, "the middleware failed"},
	}
	if name := os.Getenv(panicCase); name != "" {
		tt := cases[name]
		// connect sends one CONNECT to a new server and returns the client and whether
		// OnConnect has started.
		connect := func(t *testing.T, timeout time.Duration) (*peer, *atomic.Bool) {
			f := start(t, Options{ConnectTimeout: timeout, Adapter: func(ctx context.Context, n *Namespace) (Adapter, error) {
				a, err := memoryAdapterFactory(ctx, n)
				return &brokenAdapter{Adapter: a, method: tt.method}, err
			}})
			n := f.namespace("/")
			joined := &atomic.Bool{}
			if tt.middleware != nil {
				f.use(n, func(ctx context.Context, _ *Socket, _ json.RawMessage) error { return tt.middleware(ctx) })
				f.onConnect(n, func(ctx context.Context, _ *Socket) error {
					joined.Store(true)
					if timeout != time.Hour {
						select {} // the timer of the task ends the socket
					}
					return errors.New("rejected")
				})
			}
			p := f.dial(nil)
			p.send("0")
			return p, joined
		}
		if name != "DelAll at the deadline" {
			connect(t, time.Hour)
			select {} // the parent stops a process that does not end
		}
		// The timer calls DelAll only for a socket that has joined, which is so once
		// OnConnect has started. A deadline before that rejects the client without DelAll,
		// and the case starts again with more time. DelAll precedes the answer, so the
		// client of a socket that has joined gets none.
		atDeadline(t, 50*time.Millisecond, func(t *testing.T, timeout time.Duration) bool {
			p, joined := connect(t, timeout)
			got := p.next()
			require.False(t, joined.Load(), "the deadline ended a socket that had joined, and the process went on")
			require.Equal(t, "4"+deadlineError, got)
			return false
		})
	}
	for name, tt := range cases {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(bg, time.Minute) // only a hang reaches it
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestConnectPanic$")
			cmd.Env = append(os.Environ(), panicCase+"="+name)
			out, err := cmd.CombinedOutput()
			require.NoError(t, ctx.Err(), "the process went on: %s", out)
			require.Error(t, err)
			require.Contains(t, string(out), "panic: "+tt.message)
		})
	}
}

func TestConnectQueue(t *testing.T) {
	t.Run("order and bound", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			const count, slots = 70, 4
			f := start(t, Options{ConnectTimeout: time.Hour})
			h := newHold(t)
			name := func(i int) string { return fmt.Sprintf("/%d", i) }
			for i := range count {
				f.use(f.namespace(name(i)), h.middleware)
			}
			p := f.dial(tr)
			for i := range count {
				p.send("0" + name(i) + ",")
			}
			for i := slots + maxWaiting; i < count; i++ {
				require.Equal(t, "4"+name(i)+","+refusedError, p.next())
			}
			started := map[string]bool{}
			for range slots {
				started[h.next().nsp.name] = true
			}
			require.Equal(t, map[string]bool{"/0": true, "/1": true, "/2": true, "/3": true}, started)
			ses := f.opened(p)
			f.slots(ses, slots, maxWaiting)
			for i := slots; i < slots+maxWaiting; i++ {
				select {
				case s := <-h.entered:
					t.Fatalf("%s started without a free slot", s.nsp.name)
				default:
				}
				h.let(nil) // one slot
				require.Equal(t, name(i), h.next().nsp.name)
			}
			h.open()
			acked := map[string]bool{}
			for range slots + maxWaiting {
				got := p.next()
				nsp, _, _ := strings.Cut(got, ",")
				ackedID(t, nsp+",", got)
				acked[nsp] = true
			}
			require.Len(t, acked, slots+maxWaiting)
			f.settled(ses)
			require.Eventually(t, func() bool { return len(f.log.all()) == 2 }, waitFor, time.Millisecond)
			require.Equal(t, []string{
				"WARN socketio: unhandled error nsp=/68 err=too many concurrent connects",
				"WARN socketio: unhandled error nsp=/69 err=too many concurrent connects",
			}, f.log.all())
		})
	})

	// The auth of a task counts until the task ends, that of a waiting CONNECT until it is
	// refused, ends or its task ends; the callbacks of an ended task do not matter.
	t.Run("auth", func(t *testing.T) {
		auth := func(n int) string { return `{"a":"` + strings.Repeat("x", n-len(`{"a":""}`)) + `"}` }
		f := start(t, Options{MaxConcurrentConnects: 1, HandlerQueueBytes: 100, ConnectTimeout: time.Hour})
		h := newHold(t)
		for _, name := range []string{"/a", "/b", "/c", "/d"} {
			f.use(f.namespace(name), h.middleware)
		}
		p := f.dial(nil)
		p.send("0/d," + auth(101))
		require.Equal(t, "4/d,"+refusedError, p.next(), "a slot is free")
		p.send("0/a," + auth(60))
		require.Equal(t, "/a", h.next().nsp.name)
		p.send("0/b," + auth(41))
		require.Equal(t, "4/b,"+refusedError, p.next())
		p.send("0/b," + auth(40))
		p.send("0/c," + auth(10))
		require.Equal(t, "4/c,"+refusedError, p.next())
		p.send("1/b,") // its bytes are free
		p.send("0/c," + auth(40))
		p.send("1/a,") // its callback goes on
		p.send("0/d," + auth(60))
		p.send("0/b," + auth(10))
		require.Equal(t, "4/b,"+refusedError, p.next())
		ses := f.opened(p)
		f.slots(ses, 1, 2)
		h.let(nil)
		require.Equal(t, "/c", h.next().nsp.name)
		h.let(nil)
		ackedID(t, "0/c,", p.next())
		require.Equal(t, "/d", h.next().nsp.name)
		p.send("0/b," + auth(40)) // the acked /c does not count
		f.slots(ses, 1, 1)        // it waits while the auth of /d counts, or it would fit anyway
		h.open()
		ackedID(t, "0/d,", p.next())
		ackedID(t, "0/b,", p.next())
		f.settled(ses)
	})

	// A namespace without callbacks needs a slot as well, for which its answer waits.
	t.Run("no callbacks", func(t *testing.T) {
		f := start(t, Options{MaxConcurrentConnects: 1, ConnectTimeout: time.Hour})
		h := newHold(t)
		f.use(f.namespace("/"), h.middleware)
		f.namespace("/b")
		p := f.dial(nil)
		p.send("0")
		h.next()
		p.send("0/b,")
		f.slots(f.opened(p), 1, 1)
		h.let(nil)
		ackedID(t, "0", p.next())
		ackedID(t, "0/b,", p.next())
	})

	// A CONNECT that waited gets the callbacks that are registered when its task starts.
	t.Run("registration", func(t *testing.T) {
		f := start(t, Options{MaxConcurrentConnects: 1, ConnectTimeout: time.Hour})
		h := newHold(t)
		f.use(f.namespace("/"), h.middleware)
		b := f.namespace("/b")
		p := f.dial(nil)
		p.send("0")
		s := h.next()
		p.send("0/b,")
		f.slots(s.ses, 1, 1)
		f.use(b, func(context.Context, *Socket, json.RawMessage) error { return errors.New("no") })
		h.let(nil)
		ackedID(t, "0", p.next())
		require.Equal(t, `4/b,{"message":"no"}`, p.next())
	})
}

func TestConnectReplaced(t *testing.T) {
	// authOf returns a middleware that reports the auth of the socket and then runs h.
	authOf := func(h *hold, got chan<- string) Middleware {
		return func(ctx context.Context, s *Socket, auth json.RawMessage) error {
			got <- string(auth)
			return h.run(ctx, s)
		}
	}

	t.Run("running", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			f := start(t, Options{ConnectTimeout: time.Hour})
			n := f.namespace("/")
			h, got := newHold(t), make(chan string, 8)
			f.use(n, authOf(h, got))
			var opened atomic.Int32
			f.onConnect(n, func(context.Context, *Socket) error { opened.Add(1); return nil })
			left := f.onDisconnect(n)
			p := f.dial(tr)
			p.send(`0{"n":1}`)
			first := h.next()
			p.send(`0{"n":2}`)
			f.endedFor(first, leftFirst)
			ses := first.ses
			// It waits for the callback of the first, although other slots are free, and
			// the newest one takes its place.
			f.slots(ses, 1, 1)
			p.send(`0{"n":3}`)
			p.send("0/none,")
			require.Contains(t, p.next(), "Invalid namespace") // the CONNECT before it was handled
			f.slots(ses, 1, 1)
			select {
			case <-h.entered:
				t.Fatal("the replacement started beside the callback")
			default:
			}
			h.let(nil)
			s := h.next()
			h.let(nil)
			require.Equal(t, s.ID(), ackedID(t, "0", p.next()))
			require.Equal(t, `{"n":1}`, receive(t, got))
			require.Equal(t, `{"n":3}`, receive(t, got))
			require.Empty(t, got)
			f.settled(ses)
			require.EqualValues(t, 1, opened.Load(), "OnConnect of the task that was replaced")
			left.none(t)
		})
	})

	// A waiting CONNECT keeps its place, and the slot of a replaced task goes to the
	// replacement before the CONNECTs that arrived earlier.
	t.Run("waiting", func(t *testing.T) {
		f := start(t, Options{MaxConcurrentConnects: 1, ConnectTimeout: time.Hour})
		h, got := newHold(t), make(chan string, 8)
		for _, name := range []string{"/a", "/b", "/c"} {
			f.use(f.namespace(name), authOf(h, got))
		}
		p := f.dial(nil)
		for _, text := range []string{`0/a,{"n":1}`, `0/b,{"n":2}`, `0/c,{"n":3}`, `0/b,{"n":4}`, `0/a,{"n":5}`} {
			p.send(text)
		}
		require.Equal(t, `{"n":1}`, receive(t, got))
		f.slots(f.opened(p), 1, 3)
		h.let(nil)
		for i, want := range []string{`{"n":5}`, `{"n":4}`, `{"n":3}`} {
			require.Equal(t, want, receive(t, got))
			h.let(nil)
			ackedID(t, "0/"+[]string{"a", "b", "c"}[i]+",", p.next())
		}
		f.settled(f.opened(p))
	})

	// The first task ends although the second CONNECT is refused.
	t.Run("refused", func(t *testing.T) {
		f := start(t, Options{ConnectTimeout: time.Hour, HandlerQueueBytes: 100})
		n, b := f.namespace("/"), f.namespace("/b")
		h := newHold(t)
		f.onConnect(n, h.run)
		f.use(b, h.middleware)
		left, bLeft := f.onDisconnect(n), f.onDisconnect(b)
		large := `{"a":"` + strings.Repeat("x", 100) + `"}`
		p := f.dial(nil)
		p.send("0")
		first := h.next()
		p.send("0" + large)
		require.Equal(t, "4"+refusedError, p.next())
		f.endedFor(first, leftFirst)
		h.let(nil)
		require.Equal(t, "/ "+leftFirst, receive(t, left))
		f.settled(first.ses)
		p.send("0/b,")
		first = h.next()
		p.send("0/b," + large)
		require.Equal(t, "4/b,"+refusedError, p.next())
		h.let(nil)
		f.settled(first.ses)
		bLeft.none(t)

		// Its auth fits only without that of the task it ends, running and waiting.
		half := `{"a":"` + strings.Repeat("x", 60) + `"}`
		p.send("0/b," + half)
		h.next()
		p.send("0/b," + half)
		p.send("0/b," + half)
		// One CONNECT waits after the second of them and after the third. The answer shows
		// that the reader has handled both: the third would else end the task of the second.
		p.send("0/none,")
		require.Contains(t, p.next(), "Invalid namespace")
		f.slots(first.ses, 1, 1)
		h.let(nil)
		h.next()
		h.let(nil)
		ackedID(t, "0/b,", p.next())
		f.settled(first.ses)
		left.none(t)
	})

	// The bound of the waiting CONNECTs applies to the replacement too, which waits even
	// when a slot is free.
	t.Run("refused by the count", func(t *testing.T) {
		f := start(t, Options{MaxConcurrentConnects: maxWaiting + 2, ConnectTimeout: time.Hour})
		h := newHold(t)
		p := f.dial(nil)
		for i := range maxWaiting + 1 {
			name := fmt.Sprintf("/%d", i)
			f.use(f.namespace(name), h.middleware)
			p.send("0" + name + ",")
			h.next()
			p.send("0" + name + ",")
		}
		require.Equal(t, fmt.Sprintf("4/%d,", maxWaiting)+refusedError, p.next())
		ses := f.opened(p)
		f.slots(ses, maxWaiting+1, maxWaiting)
		// One that does not have to wait is not refused.
		f.namespace("/free")
		f.connect(p, "/free")
		h.open()
		f.settled(ses)
	})

	// A CONNECT that waits has ended too when the one after it is refused.
	t.Run("refused while the first waits", func(t *testing.T) {
		f := start(t, Options{MaxConcurrentConnects: 1, HandlerQueueBytes: 100, ConnectTimeout: time.Hour})
		h, b := newHold(t), newHold(t)
		f.use(f.namespace("/"), h.middleware)
		f.use(f.namespace("/b"), b.middleware)
		p := f.dial(nil)
		p.send("0")
		ses := h.next().ses
		p.send("0/b,")
		f.slots(ses, 1, 1)
		p.send(`0/b,{"a":"` + strings.Repeat("x", 100) + `"}`)
		require.Equal(t, "4/b,"+refusedError, p.next())
		f.slots(ses, 1, 0)
		h.let(nil)
		ackedID(t, "0", p.next())
		f.settled(ses)
		require.Empty(t, b.entered)
	})

	// With as many CONNECTs waiting as the bound admits, one that replaces a waiting one
	// needs no further place.
	t.Run("waiting in a full queue", func(t *testing.T) {
		f := start(t, Options{MaxConcurrentConnects: 1, ConnectTimeout: time.Hour})
		h, got := newHold(t), make(chan string, maxWaiting+1)
		p := f.dial(nil)
		for i := range maxWaiting + 1 {
			name := fmt.Sprintf("/%d", i)
			f.use(f.namespace(name), authOf(h, got))
			p.send("0" + name + `,{"n":1}`)
		}
		ses := h.next().ses
		f.slots(ses, 1, maxWaiting)
		last := fmt.Sprintf("0/%d,", maxWaiting)
		p.send(last + `{"n":2}`)
		p.send("0/none,")
		require.Contains(t, p.next(), "Invalid namespace", "the replacement was refused")
		h.open()
		for i := range maxWaiting + 1 {
			ackedID(t, fmt.Sprintf("0/%d,", i), p.next())
			want := `{"n":1}`
			if i == maxWaiting {
				want = `{"n":2}`
			}
			require.Equal(t, want, receive(t, got))
		}
	})

	// A replacement waits for the callbacks of the task it ended, not for the first slot that
	// gets free.
	t.Run("another slot gets free", func(t *testing.T) {
		f := start(t, Options{MaxConcurrentConnects: 2, ConnectTimeout: time.Hour})
		a, b := newHold(t), newHold(t)
		f.use(f.namespace("/a"), a.middleware)
		f.use(f.namespace("/b"), b.middleware)
		p := f.dial(nil)
		p.send("0/a,")
		ses := a.next().ses
		p.send("0/b,")
		b.next()
		p.send("0/a,")
		f.slots(ses, 2, 1)
		b.let(nil)
		ackedID(t, "0/b,", p.next())
		f.slots(ses, 1, 1)
		require.Empty(t, a.entered)
		a.let(nil)
		a.next()
		a.let(nil)
		ackedID(t, "0/a,", p.next())
	})

	// The first task has ended by itself: at its deadline, or acked and disconnected by the
	// server.
	t.Run("ended meanwhile", func(t *testing.T) {
		f := start(t, Options{ConnectTimeout: time.Hour})
		n := f.namespace("/")
		h := newHold(t)
		f.use(n, h.middleware)
		p := f.dial(nil)
		p.send("0")
		s := h.next()
		unlock := f.lock(&s.mu)
		p.send("0")
		f.waitStack("(*Socket).replace(")
		s.finish(reasonConnectTimeout, nil) // as its deadline does
		unlock()
		h.next() // it waits for no callback
		f.slots(s.ses, 2, 0)
		h.open()
		ackedID(t, "0", p.next())
	})

	// The CONNECT that waits for a slot gets one while the reader handles the next packet for
	// its namespace. Both want the lock of the session, in either order. When a goroutine that
	// has waited for more than 1 ms wakes up and finds the mutex taken again, the mutex is
	// handed over in the order of arrival, so a reader that needed it twice would be passed
	// between the two steps.
	t.Run("starts meanwhile", func(t *testing.T) {
		for _, packet := range []string{"0", "1"} {
			for _, readerFirst := range []bool{true, false} {
				t.Run(fmt.Sprintf("packet=%s readerFirst=%t", packet, readerFirst), func(t *testing.T) {
					overTransports(t, func(t *testing.T, tr transport.Transport) {
						f := start(t, Options{MaxConcurrentConnects: 1, ConnectTimeout: time.Hour})
						slot, h, auths := newHold(t), newHold(t), make(chan string, 4)
						f.use(f.namespace("/slot"), slot.middleware)
						x := f.namespace("/x")
						f.use(x, authOf(h, auths))
						var accepted atomic.Int32
						f.onConnect(x, func(context.Context, *Socket) error { accepted.Add(1); return nil })
						left := f.onDisconnect(x)
						p := f.dial(tr)
						p.send("0/slot,")
						ses := slot.next().ses
						p.send("1/slot,") // the task has ended, and its return only frees the slot
						p.send(`0/x,{"n":1}`)
						f.slots(ses, 1, 1)

						reader := func() {
							p.send(packet + `/x,` + map[string]string{"0": `{"n":2}`}[packet])
							f.waitStack("sync.(*Mutex).Lock(", "(*session).handle(")
						}
						vacate := func() {
							slot.let(nil)
							f.waitStack("sync.(*Mutex).Lock(", "(*session).vacate(")
						}
						order := []func(){reader, vacate}
						if !readerFirst {
							order = []func(){vacate, reader}
						}
						ses.mu.Lock()
						order[0]()
						order[1]()
						// The pauses only make the order likely; any other has to pass too.
						time.Sleep(2 * time.Millisecond)
						ses.mu.Unlock()
						ses.mu.Lock()
						time.Sleep(2 * time.Millisecond)
						ses.mu.Unlock()

						p.send("0/none,")
						require.Contains(t, p.next(), "Invalid namespace", "the packet closed the session or was answered")
						h.open() // the reader has handled the packet
						if packet == "1" {
							f.settled(ses)
							require.Zero(t, accepted.Load())
							require.Empty(t, x.adapter.(*memoryAdapter).sids)
						} else {
							s := f.socketOf(ses, "/x", ackedID(t, "0/x,", p.next()))
							f.settled(ses)
							for len(auths) > 1 {
								<-auths
							}
							require.Equal(t, `{"n":2}`, <-auths, "the newest auth connects")
							require.EqualValues(t, 1, accepted.Load())
							require.Len(t, x.adapter.(*memoryAdapter).sids, 1)
							p.send("0/none,")
							require.Contains(t, p.next(), "Invalid namespace", "a second answer")
							require.NoError(t, f.srv.Close())
							f.endedFor(s, "server shutting down")
							require.Equal(t, "/x server shutting down", receive(t, left))
							require.Empty(t, x.adapter.(*memoryAdapter).sids)
						}
						f.idle()
						left.none(t)
					})
				})
			}
		}
	})

	// The callbacks of the first task return after the reader has ended it and before the
	// second CONNECT is admitted: nothing would start a CONNECT that waited for them.
	t.Run("callbacks returned meanwhile", func(t *testing.T) {
		f := start(t, Options{ConnectTimeout: time.Hour})
		n := f.namespace("/")
		h := newHold(t)
		f.use(n, h.middleware)
		p := f.dial(nil)
		p.send("0")
		first := h.next()
		h.let(errors.New("denied"))
		require.Equal(t, `4{"message":"denied"}`, p.next())
		f.slots(first.ses, 0, 0)
		second, _, err := first.ses.admit(&waitingConnect{nsp: n, after: first})
		require.NoError(t, err)
		require.NotNil(t, second, "it waits for a slot that is free")
		go second.connect()
		require.Same(t, second, h.next())
		h.let(nil)
		require.Equal(t, second.ID(), ackedID(t, "0", p.next()))
	})

	t.Run("a socket that is being disconnected", func(t *testing.T) {
		held, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		a := &watchedAdapter{delAll: func() {
			once.Do(func() { close(held); <-release })
		}}
		f := start(t, Options{Adapter: a.factory})
		n := f.namespace("/")
		left := f.onDisconnect(n)
		p := f.dial(nil)
		s := f.connect(p, "/")
		done := make(chan struct{})
		go func() { defer close(done); _ = s.Disconnect() }()
		receive(t, held)
		p.send("0")
		f.waitStack("(*Socket).replace(")
		close(release)
		receive(t, done)
		got := p.next()
		if got == "1" { // written before the reader closed the session
			got = p.next()
		}
		require.Equal(t, "closed", got, "the client would ignore the ack")
		require.Equal(t, "/ server namespace disconnect", receive(t, left))
		f.idle()
		left.none(t)
	})

	// The second CONNECT meets the ack of the first: either the task has queued its ack,
	// and the CONNECT for a connected namespace closes the session, or it was replaced.
	t.Run("crossing the ack", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			f := start(t, Options{ConnectTimeout: time.Hour})
			n := f.namespace("/")
			h := newHold(t)
			var accepted atomic.Int32
			f.onConnect(n, func(ctx context.Context, s *Socket) error {
				err := h.run(ctx, s)
				accepted.Add(1)
				return err
			})
			left := f.onDisconnect(n)
			for range 30 {
				p := f.dial(tr)
				p.send("0")
				ses := h.next().ses
				passed := make(chan struct{})
				go func() { defer close(passed); h.pass <- nil }()
				p.send("0")
				reason := receive(t, left)
				receive(t, passed)
				if reason == "/ parse error" { // acked
					continue
				}
				require.Equal(t, "/ "+leftFirst, reason)
				h.next()
				h.let(nil)
				ackedID(t, "0", p.next())
				f.settled(ses)
				require.NoError(t, p.conn.Close())
				require.Equal(t, "/ transport close", receive(t, left))
			}
			f.idle()
			left.none(t)
			require.Eventually(t, func() bool { return f.srv.engine.Count() == 0 }, waitFor, time.Millisecond)
		})
	})
}

func TestConnectBudget(t *testing.T) {
	reserved := func(nsp string) int { return controlBytes + len(nsp) }

	// What OnConnect was allowed to send does not close the session when the answer follows.
	t.Run("filled in OnConnect", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			pkt := event(`["x"]`)
			size := len(`2["x"]`)
			for name, opts := range map[string]Options{
				"groups": {OutboundQueueGroups: 4},
				"bytes":  {OutboundQueueBytes: reserved("/") + 3*size},
			} {
				t.Run(name, func(t *testing.T) {
					f := start(t, opts)
					n := f.namespace("/")
					f.onConnect(n, func(_ context.Context, s *Socket) error {
						for range 3 {
							if err := s.SendPacket(bg, pkt); err != nil {
								return err
							}
						}
						return nil
					})
					p := f.dial(tr)
					s := f.connect(p, "/")
					for range 3 {
						require.Equal(t, `2["x"]`, p.next())
					}
					f.queued(s.ses, 0)
					f.settled(s.ses)
					require.True(t, s.Connected())
				})
			}
		})
	})

	// Packets that wait behind the CONNECT ack count in OutboundQueueGroups when they are
	// sent, with the group of the answer.
	t.Run("held groups", func(t *testing.T) {
		f := start(t, Options{OutboundQueueGroups: 4, ConnectTimeout: time.Hour})
		n := f.namespace("/")
		h := newHold(t)
		f.onConnect(n, h.run)
		p := f.dial(nil)
		p.send("0")
		s := h.next()
		for range 3 {
			require.NoError(t, s.SendPacket(bg, event(`["x"]`)))
		}
		require.ErrorIs(t, s.SendPacket(bg, event(`["x"]`)), ErrWriteBufferFull)
		require.Equal(t, "closed", p.next())
		f.endedFor(s, "write buffer full")
	})

	// The held packets of four tasks count in the one budget of their session.
	t.Run("across the tasks", func(t *testing.T) {
		const tasks, each = 4, 1000
		names := []string{"/0", "/1", "/2", "/3"}
		f := start(t, Options{OutboundQueueBytes: tasks*reserved("/0") + 3*each, ConnectTimeout: time.Hour})
		h := newHold(t)
		var left []ends
		p := f.dial(nil)
		var sockets []*Socket
		for _, name := range names {
			n := f.namespace(name)
			f.onConnect(n, h.run)
			left = append(left, f.onDisconnect(n))
			p.send("0" + name + ",")
			sockets = append(sockets, h.next())
		}
		pkt := event(`["` + strings.Repeat("x", each-len(`2/0,[""]`)) + `"]`)
		for _, s := range sockets[:3] {
			require.NoError(t, s.SendPacket(bg, pkt))
		}
		require.ErrorIs(t, sockets[3].SendPacket(bg, pkt), ErrWriteBufferFull)
		require.Equal(t, "closed", p.next())
		h.open()
		for i, s := range sockets {
			f.endedFor(s, "write buffer full")
			require.Equal(t, names[i]+" write buffer full", receive(t, left[i]))
			f.holdsNothing(s)
		}
		f.settled(sockets[0].ses)
		require.Equal(t, []string{"WARN socketio: unhandled error nsp=/3 err=socketio: write buffer full"}, f.log.all())
	})

	// The answer of a task that starts does not fit: on the reader, and when a CONNECT that
	// waited gets a slot.
	t.Run("failed reservation", func(t *testing.T) {
		for name, opts := range map[string]Options{
			"groups": {OutboundQueueGroups: 2, MaxConcurrentConnects: 1, ConnectTimeout: time.Hour},
			"bytes":  {OutboundQueueBytes: 2*reserved("/b") - 1, MaxConcurrentConnects: 1, ConnectTimeout: time.Hour},
		} {
			for _, waits := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s waits=%t", name, waits), func(t *testing.T) {
					f := start(t, opts)
					root, b, c := f.namespace("/"), f.namespace("/b"), f.namespace("/c")
					h := newHold(t)
					var calls atomic.Int32
					count := func(context.Context, *Socket, json.RawMessage) error { calls.Add(1); return nil }
					f.use(b, count)
					f.use(c, h.middleware)
					left, bLeft := f.onDisconnect(root), f.onDisconnect(b)
					p, s := f.connectPoller()
					if waits {
						p.post("40/c,")
						h.next()
						p.post("40/b,")
						f.slots(s.ses, 1, 1)
						p.post("41/c,") // its reservation is returned, its slot is not
					}
					pkt := event(`["` + strings.Repeat("x", reserved("/b")-len(`2[""]`)) + `"]`)
					if name == "groups" {
						require.NoError(t, s.SendPacket(bg, event(`["x"]`)))
						pkt = event(`["x"]`)
					}
					require.Eventually(t, func() bool { // until the reader has handled the DISCONNECT
						s.ses.out.mu.Lock()
						defer s.ses.out.mu.Unlock()
						return s.ses.out.kept == 0
					}, waitFor, time.Millisecond)
					require.NoError(t, s.SendPacket(bg, pkt))
					if waits {
						h.let(nil)
					} else {
						p.post("40/b,")
					}
					f.endedFor(s, "write buffer full")
					require.Equal(t, "/ write buffer full", receive(t, left))
					f.idle()
					require.Zero(t, calls.Load(), "a middleware ran without the reservation")
					bLeft.none(t)
					f.settled(s.ses)
					require.Equal(t, "forced close", s.ses.conn.CloseReason())
					require.Eventually(t, func() bool { return len(f.log.all()) == 1 }, waitFor, time.Millisecond)
					require.Equal(t, "WARN socketio: unhandled error nsp=/b err=socketio: write buffer full", f.log.all()[0])
				})
			}
		}
	})

	t.Run("reservation of the queue", func(t *testing.T) {
		q := newOutbound(3, 100)
		require.NoError(t, q.reserve(60))
		require.NoError(t, q.push(group{size: 40}))
		require.Equal(t, [3]int{1, 1, 100}, [3]int{q.count, q.kept, q.bytes})
		q.settle(1, 60, group{size: 10}, group{size: 10}, group{size: 10})
		require.Equal(t, [3]int{4, 0, 70}, [3]int{q.count, q.kept, q.bytes}, "a farewell passes a full queue")
		require.ErrorIs(t, q.reserve(1), ErrWriteBufferFull)
		require.ErrorIs(t, q.reserve(1), ErrSocketClosed, "the queue is closed")

		q = newOutbound(3, 100)
		require.NoError(t, q.reserve(60))
		q.seal()
		require.True(t, q.finish(), "nothing is queued: a reservation is not written")
		require.False(t, q.unsent())
		q.settle(1, 60, group{size: 10})
		require.Equal(t, [3]int{}, [3]int{q.count, q.kept, q.bytes}, "a sealed queue drops the answer")
	})
}

// TestConnectNoAnswer: a task that its session ends sends nothing, and OnDisconnect follows
// exactly when OnConnect returns nil, with the reason of the end.
func TestConnectNoAnswer(t *testing.T) {
	shutdown := func(f *fixture) <-chan error {
		done := make(chan error, 1)
		go func() { done <- f.srv.Shutdown(bg) }()
		return done
	}
	for _, tt := range []struct {
		name, reason string
		end          func(f *fixture, p *peer) <-chan error // of Shutdown
	}{
		{"lost session", "transport close", func(_ *fixture, p *peer) <-chan error { _ = p.conn.Close(); return nil }},
		{"replacement", leftFirst, func(_ *fixture, p *peer) <-chan error { p.send("0"); return nil }},
		{"DISCONNECT", leftFirst, func(_ *fixture, p *peer) <-chan error { p.send("1"); return nil }},
		{"violation", "parse error", func(_ *fixture, p *peer) <-chan error { p.send("1/b,"); return nil }},
		{"Shutdown", "server shutting down", func(f *fixture, _ *peer) <-chan error { return shutdown(f) }},
		{"Close", "server shutting down", func(f *fixture, _ *peer) <-chan error { require.NoError(t, f.srv.Close()); return nil }},
	} {
		for _, reject := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s reject=%t", tt.name, reject), func(t *testing.T) {
				overTransports(t, func(t *testing.T, tr transport.Transport) {
					f := start(t, Options{ConnectTimeout: time.Hour})
					n := f.namespace("/")
					h := newHold(t)
					var mu sync.Mutex
					stored := map[*Socket]bool{}
					f.onConnect(n, func(ctx context.Context, s *Socket) error {
						err := h.run(ctx, s)
						if err == nil {
							mu.Lock()
							defer mu.Unlock()
							stored[s] = true
						}
						return err
					})
					calls := make(chan string, 8)
					require.NoError(t, n.OnDisconnect(func(ctx context.Context, s *Socket, reason string) {
						mu.Lock()
						defer mu.Unlock()
						if !stored[s] {
							reason += " of an unknown socket"
						}
						delete(stored, s)
						if ctx.Err() != nil || s.Connected() || n.adapter.SocketRooms(s.ID()) != nil {
							reason += " with a wrong state"
						}
						calls <- reason
					}))
					p := f.dial(tr)
					p.send("0")
					s := h.next()
					require.NoError(t, s.SendPacket(bg, event(`["held"]`)))
					done := tt.end(f, p)
					f.endedFor(s, tt.reason)
					require.ErrorIs(t, s.SendPacket(bg, event(`["late"]`)), ErrSocketClosed)
					var result error
					if reject {
						result = errors.New("rejected")
					}
					if done != nil { // Shutdown waits for the callback, whose session has closed
						require.Equal(t, "closed", p.next())
						f.waited()
						select {
						case err := <-done:
							t.Fatalf("Shutdown returned %v while OnConnect runs", err)
						default:
						}
					}
					h.let(result)
					if !reject {
						require.Equal(t, tt.reason, receive(t, calls))
					}
					switch tt.name {
					case "replacement":
						second := h.next()
						h.let(nil)
						require.Equal(t, second.ID(), ackedID(t, "0", p.next()), "the first was answered")
						p.send("1")
						require.Equal(t, leftFirst, receive(t, calls))
					case "DISCONNECT": // the next answer is that of another namespace
						p.send("0/none,")
						require.Contains(t, p.next(), "Invalid namespace")
					case "lost session":
					default:
						require.Equal(t, "closed", p.next())
					}
					if done != nil {
						require.NoError(t, receive(t, done))
					}
					f.idle()
					require.Empty(t, calls)
					f.settled(s.ses)
				})
			})
		}
	}

	// Shutdown drains a session with a queue: the running and the waiting CONNECT get no
	// answer, and what is queued arrives.
	t.Run("drain", func(t *testing.T) {
		f := start(t, Options{MaxConcurrentConnects: 1, ConnectTimeout: time.Hour})
		f.namespace("/")
		b, c := f.namespace("/b"), f.namespace("/c")
		var calls atomic.Int32
		running := make(chan *Socket, 1)
		f.use(b, func(ctx context.Context, s *Socket, _ json.RawMessage) error {
			running <- s
			<-ctx.Done()
			return ctx.Err()
		})
		f.use(c, func(context.Context, *Socket, json.RawMessage) error { calls.Add(1); return nil })
		p, s := f.connectPoller()
		p.post("40/b,", "40/c,")
		task := receive(t, running)
		f.slots(s.ses, 1, 1)
		require.NoError(t, s.SendPacket(bg, event(`["last"]`)))
		done := shutdown(f)
		f.endedFor(task, "server shutting down")
		f.settled(s.ses)
		require.Equal(t, []string{`42["last"]`}, p.poll())
		require.NoError(t, receive(t, done))
		require.Zero(t, calls.Load(), "the waiting CONNECT started")
	})

	// A CONNECT that waits is forgotten with the session, also while callbacks block.
	t.Run("waiting", func(t *testing.T) {
		f := start(t, Options{MaxConcurrentConnects: 1, ConnectTimeout: time.Hour})
		h := newHold(t)
		f.use(f.namespace("/"), h.middleware)
		f.use(f.namespace("/b"), func(context.Context, *Socket, json.RawMessage) error {
			t.Error("the waiting CONNECT started")
			return nil
		})
		p := f.dial(nil)
		p.send("0")
		s := h.next()
		p.send(`0/b,{"token":"b"}`)
		f.slots(s.ses, 1, 1)
		require.NoError(t, f.srv.Close())
		f.slots(s.ses, 1, 0)
		h.let(nil)
		f.settled(s.ses)
	})

	// The session begins to drain between the return of OnConnect and the answer, and has not
	// reached the socket: the task finds that it may not answer and ends the socket itself.
	// The reason is that of the session, also after a Disconnect. The writer is held in a
	// write, or it would end the session, and the socket with it, before the task looks.
	t.Run("before the answer", func(t *testing.T) {
		for _, disconnect := range []bool{false, true} {
			f, g := startGated(t, Options{ConnectTimeout: time.Hour})
			n := f.namespace("/")
			h := newHold(t)
			f.onConnect(n, h.run)
			left := f.onDisconnect(n)
			f.namespace("/w")
			p := f.dial(nil)
			w := f.connect(p, "/w")
			p.send("0")
			s := h.next()
			if disconnect {
				require.NoError(t, s.Disconnect())
			}
			reopen := f.stallWriter(g, w)
			beginDrain(s.ses, reasonShutdown)
			require.True(t, s.Connected(), "the test ended the socket")
			h.let(nil)
			f.slots(s.ses, 0, 0) // the task has returned
			s.mu.Lock()
			acked, ended, reason := s.acked, s.ended, s.reason
			s.mu.Unlock()
			require.False(t, acked, "an ack on a session that drains")
			require.True(t, ended, "the task left the socket to the session")
			require.Equal(t, "server shutting down", reason)
			require.Equal(t, "/ server shutting down", receive(t, left))
			f.idle()
			left.none(t)
			reopen()
			require.Equal(t, `2/w,["last"]`, p.next())
			require.Equal(t, "closed", p.next(), "the client got an answer")
		}
	})

	// Every caller of Shutdown waits for the callbacks, and the adapters are closed only then.
	t.Run("Shutdown twice", func(t *testing.T) {
		closed := make(chan struct{})
		a := &watchedAdapter{closing: func() error { close(closed); return nil }}
		f := start(t, Options{ConnectTimeout: time.Hour, Adapter: a.factory})
		h := newHold(t)
		f.use(f.namespace("/"), h.middleware)
		p := f.dial(nil)
		p.send("0")
		h.next()
		first := shutdown(f)
		f.waited()
		returned := f.srv.userCode.returned() // as a second Shutdown waits
		second := shutdown(f)
		select {
		case <-closed:
			t.Fatal("the adapter was closed while a callback runs")
		default:
		}
		h.let(nil)
		receive(t, returned)
		require.NoError(t, receive(t, first))
		require.NoError(t, receive(t, second))
		receive(t, closed)
	})

	// Whatever ends the socket after its session has begun to end and before it reaches the
	// socket: the reason is that of the session, whose cause was first. The writer is held in
	// a write, or it would end the session and the socket before the end that the case names.
	t.Run("reason of the session", func(t *testing.T) {
		expired, cancel := context.WithDeadline(bg, time.Now().Add(-time.Second))
		defer cancel()
		for name, end := range map[string]func(s *Socket) bool{ // whether the call ended the socket
			"deadline": func(s *Socket) bool { s.expire(expired); return true },
			"replacement": func(s *Socket) bool {
				first, err := s.replace()
				require.NoError(t, err)
				return first == s
			},
			"DISCONNECT": func(s *Socket) bool { return s.end(reasonClientDisconnect) },
		} {
			t.Run(name, func(t *testing.T) {
				f, g := startGated(t, Options{ConnectTimeout: time.Hour})
				n := f.namespace("/")
				h := newHold(t)
				f.onConnect(n, h.run)
				left := f.onDisconnect(n)
				f.namespace("/w")
				p := f.dial(nil)
				w := f.connect(p, "/w")
				p.send("0")
				s := h.next()
				reopen := f.stallWriter(g, w)
				beginDrain(s.ses, reasonShutdown)
				require.True(t, s.Connected(), "the test ended the socket")
				require.True(t, end(s), "the socket had ended before")
				f.endedFor(s, "server shutting down")
				h.let(nil)
				require.Equal(t, "/ server shutting down", receive(t, left))
				f.idle()
				left.none(t)
				reopen()
				require.Equal(t, `2/w,["last"]`, p.next())
				require.Equal(t, "closed", p.next())
			})
		}
	})

	// Shutdown waits for the callback that calls it and so returns when its ctx ends, here
	// with the socket. Close waits for no callback.
	t.Run("called from OnConnect", func(t *testing.T) {
		for want, end := range map[error]func(*Server, context.Context) error{
			context.Canceled: (*Server).Shutdown,
			nil:              func(srv *Server, _ context.Context) error { return srv.Close() },
		} {
			f := start(t, Options{ConnectTimeout: time.Hour})
			n := f.namespace("/")
			result := make(chan error, 1)
			f.onConnect(n, func(ctx context.Context, _ *Socket) error {
				result <- end(f.srv, ctx)
				return nil
			})
			left := f.onDisconnect(n)
			p := f.dial(nil)
			p.send("0")
			require.ErrorIs(t, receive(t, result), want)
			require.Equal(t, "/ server shutting down", receive(t, left))
			require.Equal(t, "closed", p.next())
			f.idle()
			left.none(t)
		}
	})

	t.Run("Shutdown at its deadline", func(t *testing.T) {
		f := start(t, Options{ConnectTimeout: time.Hour})
		h := newHold(t)
		f.use(f.namespace("/"), h.middleware)
		p := f.dial(nil)
		p.send("0")
		h.next()
		ctx, cancel := context.WithCancel(bg)
		cancel()
		require.ErrorIs(t, f.srv.Shutdown(ctx), context.Canceled, "a middleware still runs")
		h.open()
		f.idle()
		require.NoError(t, f.srv.Shutdown(ctx))
	})
}

// TestConnectPending covers the pending row of ROADMAP 2.3, Packets by state, except its
// CONNECT (TestConnectReplaced).
func TestConnectPending(t *testing.T) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		f := start(t, Options{MaxConcurrentConnects: 1, ConnectTimeout: time.Hour})
		h := newHold(t)
		n, b := f.namespace("/"), f.namespace("/b")
		f.use(n, h.middleware)
		f.use(b, h.middleware)
		var opened atomic.Int32
		f.onConnect(n, func(context.Context, *Socket) error { opened.Add(1); return nil })
		left, bLeft := f.onDisconnect(n), f.onDisconnect(b)
		p := f.dial(tr)
		p.send("0")
		s := h.next()
		p.send("0/b,")
		f.slots(s.ses, 1, 1)
		for _, text := range []string{`2["a"]`, `31[]`, `2/b,["a"]`, `3/b,1[]`} {
			p.send(text)
		}
		p.send("1/b,") // it waits
		f.slots(s.ses, 1, 0)
		require.True(t, s.Connected(), "an EVENT for a pending namespace ended it")
		p.send("1") // it runs
		f.endedFor(s, leftFirst)
		f.slots(s.ses, 1, 0) // the callback keeps the slot
		p.send("0/b,")       // a new CONNECT
		f.slots(s.ses, 1, 1)
		h.let(nil)
		require.Equal(t, "/b", h.next().nsp.name)
		h.let(nil)
		ackedID(t, "0/b,", p.next())
		f.idle()
		require.Zero(t, opened.Load(), "OnConnect of a client that has left")
		left.none(t)
		require.Equal(t, []string{
			"DEBUG socketio: packet dropped nsp=/ type=EVENT",
			"DEBUG socketio: packet dropped nsp=/ type=ACK",
			"DEBUG socketio: packet dropped nsp=/b type=EVENT",
			"DEBUG socketio: packet dropped nsp=/b type=ACK",
		}, f.log.all())

		p.send("1") // free now
		require.Equal(t, "closed", p.next())
		require.Equal(t, "/b parse error", receive(t, bLeft))
	})

	for name, text := range map[string]string{"running": `4{"message":"a"}`, "waiting": `4/b,{"message":"a"}`} {
		t.Run("CONNECT_ERROR for a "+name+" one", func(t *testing.T) {
			f := start(t, Options{MaxConcurrentConnects: 1, ConnectTimeout: time.Hour})
			h := newHold(t)
			f.use(f.namespace("/"), h.middleware)
			f.namespace("/b")
			p := f.dial(nil)
			p.send("0")
			s := h.next()
			p.send("0/b,")
			f.slots(s.ses, 1, 1)
			p.send(text)
			require.Equal(t, "closed", p.next())
			f.endedFor(s, "parse error")
			h.let(nil)
			f.settled(s.ses)
		})
	}
}

// TestConnectWaitTimeout: a CONNECT behind callbacks that never return closes the session
// ConnectTimeout after its arrival.
func TestConnectWaitTimeout(t *testing.T) {
	// overdue requires the end of the session for the CONNECT of nsp that was sent after
	// begin, and not before its ConnectTimeout. logged are the records before that end.
	overdue := func(t *testing.T, f *fixture, p *peer, s *Socket, left ends, begin time.Time, nsp string, logged ...string) {
		t.Helper()
		require.Equal(t, "/ handler queue full", receive(t, left))
		require.GreaterOrEqual(t, time.Since(begin), f.srv.opts.ConnectTimeout)
		f.endedFor(s, "handler queue full")
		require.Equal(t, "closed", p.next())
		require.Equal(t, "forced close", s.ses.conn.CloseReason())
		logged = append(logged, "WARN socketio: unhandled error nsp="+nsp+" err="+errConnectWait.Error())
		require.Eventually(t, func() bool { return len(f.log.all()) == len(logged) }, waitFor, time.Millisecond)
		require.Equal(t, logged, f.log.all())
	}

	t.Run("waiting", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			f := start(t, Options{MaxConcurrentConnects: 1, ConnectTimeout: 100 * time.Millisecond})
			h := newHold(t)
			root, b := f.namespace("/"), f.namespace("/b")
			f.use(f.namespace("/a"), h.middleware)
			var calls atomic.Int32
			f.use(b, func(context.Context, *Socket, json.RawMessage) error { calls.Add(1); return nil })
			left := f.onDisconnect(root)
			p := f.dial(tr)
			s := f.connect(p, "/")
			p.send("0/a,")
			h.next()
			require.Equal(t, "4/a,"+deadlineError, p.next())
			begin := time.Now()
			p.send("0/b,")
			overdue(t, f, p, s, left, begin, "/b")
			h.open()
			f.idle()
			require.Zero(t, calls.Load())
			f.settled(s.ses)
		})
	})

	t.Run("replacement", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			// Three steps have to precede a deadline, and the case starts again with more time
			// when one does not: OnConnect starts before the deadline of its task, the
			// replacement arrives before it too, or it replaces nothing, and the newest
			// CONNECT arrives before the ConnectTimeout of the replacement that waits, which
			// would close the session for the older one.
			run := func(t *testing.T, timeout time.Duration) bool {
				f := start(t, Options{ConnectTimeout: timeout})
				h := newHold(t)
				root, a := f.namespace("/"), f.namespace("/a")
				var calls atomic.Int32
				f.onConnect(a, func(ctx context.Context, s *Socket) error { calls.Add(1); return h.run(ctx, s) })
				left, aLeft := f.onDisconnect(root), f.onDisconnect(a)
				p := f.dial(tr)
				s := f.connect(p, "/")
				p.send("0/a,")
				task, got := h.nextOr(p)
				if task == nil {
					require.Equal(t, "4/a,"+deadlineError, got)
					return false
				}
				p.send(`0/a,{"first":1}`)
				receive(t, task.Context().Done())
				task.mu.Lock()
				reason := task.reason
				task.mu.Unlock()
				if reason == reasonConnectTimeout {
					h.open()
					return false
				}
				require.Equal(t, leftFirst, reason)
				// The newest CONNECT waits from its own arrival, behind the same callback.
				begin := time.Now()
				p.send("0/a,")
				p.send("0/none,") // answered when the session was open after the CONNECT before it
				if got = p.next(); got == "closed" {
					h.open()
					return false
				}
				require.Contains(t, got, "Invalid namespace")
				overdue(t, f, p, s, left, begin, "/a", "WARN socketio: unhandled error nsp=/none err=Invalid namespace")
				h.open()
				require.Equal(t, "/a "+leftFirst, receive(t, aLeft))
				f.idle()
				require.EqualValues(t, 1, calls.Load())
				f.settled(s.ses)
				return true
			}
			atDeadline(t, 100*time.Millisecond, run)
		})
	})

	// A CONNECT that takes the place of one that waits has its own ConnectTimeout, from its
	// own arrival.
	t.Run("replacement of a waiting one", func(t *testing.T) {
		atDeadline(t, 200*time.Millisecond, func(t *testing.T, timeout time.Duration) bool {
			f := start(t, Options{MaxConcurrentConnects: 1, ConnectTimeout: timeout})
			h := newHold(t)
			root := f.namespace("/")
			left := f.onDisconnect(root)
			f.use(f.namespace("/a"), h.middleware)
			f.namespace("/b")
			p := f.dial(nil)
			f.connect(p, "/")
			p.send("0/a,")
			h.next()
			require.Equal(t, "4/a,"+deadlineError, p.next())
			p.send("0/b,")
			time.Sleep(timeout / 2) // the wait that the second must not inherit
			begin := time.Now()
			p.send("0/b,")
			p.send("0/none,")
			got := p.next()
			if got == "closed" { // a slow machine: the first waited too long
				return false
			}
			require.Contains(t, got, "Invalid namespace")
			require.Equal(t, "/ handler queue full", receive(t, left))
			require.GreaterOrEqual(t, time.Since(begin), timeout)
			return true
		})
	})

	// A timer that has fired finds that its CONNECT has started or was withdrawn.
	t.Run("started meanwhile", func(t *testing.T) {
		f := start(t, Options{MaxConcurrentConnects: 1, ConnectTimeout: time.Hour})
		h := newHold(t)
		f.use(f.namespace("/"), h.middleware)
		f.use(f.namespace("/b"), h.middleware)
		p := f.dial(nil)
		p.send("0")
		ses := h.next().ses
		p.send("0/b,")
		f.slots(ses, 1, 1)
		ses.mu.Lock()
		w := ses.waiting[0]
		ses.mu.Unlock()
		h.let(nil)
		h.next()
		ses.overdue(w)
		h.let(nil)
		ackedID(t, "0", p.next())
		ackedID(t, "0/b,", p.next())
	})
}

func TestDisconnectInConnect(t *testing.T) {
	fail := errors.New("failed")
	tests := []struct {
		name    string
		in      string // the callback during which the application ends the socket
		result  error
		after   func(p *peer) // the end comes from the client, while the callback runs
		timeout time.Duration
		wire    []string // "ack" for the CONNECT ack
		reason  string   // of OnDisconnect
	}{
		{name: "middleware", in: "middleware", wire: []string{"4" + closedError}},
		{name: "middleware that rejects", in: "middleware", result: fail, wire: []string{`4{"message":"failed"}`}},
		{name: "OnConnect", in: "OnConnect", wire: []string{"ack", `2["one"]`, `2["two"]`, "1"}, reason: reasonServerDisconnect},
		{name: "OnConnect that rejects", in: "OnConnect", result: fail, wire: []string{`4{"message":"failed"}`}},
		{name: "middleware at the deadline", in: "middleware", timeout: 100 * time.Millisecond, wire: []string{"4" + deadlineError}},
		{name: "OnConnect at the deadline", in: "OnConnect", timeout: 100 * time.Millisecond, wire: []string{"4" + deadlineError}, reason: reasonConnectTimeout},
		{name: "OnConnect without an answer", in: "OnConnect", after: func(p *peer) { p.send("1") }, reason: leftFirst},
	}
	for _, tt := range tests {
		for how, end := range map[leaving]func(*Socket) error{leaveNamespace: (*Socket).Disconnect, leaveSession: (*Socket).Close} {
			// run reports false when the deadline was before the callback started or before
			// the end was recorded.
			run := func(t *testing.T, tr transport.Transport, timeout time.Duration) bool {
				f := start(t, Options{ConnectTimeout: timeout})
				n, b := f.namespace("/"), f.namespace("/b")
				h := newHold(t)
				var later atomic.Int32
				if tt.in == "middleware" {
					f.use(n, h.middleware, func(context.Context, *Socket, json.RawMessage) error { later.Add(1); return nil })
					f.onConnect(n, func(context.Context, *Socket) error { later.Add(1); return nil })
				} else {
					f.onConnect(n, h.run)
				}
				left, bLeft := f.onDisconnect(n), f.onDisconnect(b)
				p := f.dial(tr)
				f.connect(p, "/b")
				p.send("0")
				s, got := h.nextOr(p)
				if s == nil {
					require.Equal(t, "4"+deadlineError, got)
					require.NotZero(t, tt.timeout, "a deadline after an hour")
					return false
				}
				if tt.timeout == 0 {
					require.NoError(t, s.SendPacket(bg, event(`["one"]`)))
					require.NoError(t, end(s))
					require.True(t, s.Connected(), "it goes on until the callback returns")
					require.NoError(t, end(s), "a second call")
					require.NoError(t, s.Disconnect(), "a Disconnect does not overwrite a Close")
					require.NoError(t, s.SendPacket(bg, event(`["two"]`)))
				} else {
					require.NoError(t, end(s))
				}
				s.mu.Lock()
				recorded := s.leaving == how
				s.mu.Unlock()
				if !recorded { // the socket had ended
					h.open()
					return false
				}
				if tt.after != nil {
					tt.after(p)
					receive(t, s.Context().Done())
				}
				if tt.timeout == 0 {
					h.let(tt.result)
				}
				for _, want := range tt.wire {
					if want == "ack" {
						require.Equal(t, s.ID(), ackedID(t, "0", p.next()))
					} else {
						require.Equal(t, want, p.next())
					}
				}
				if tt.timeout != 0 {
					h.let(nil) // after the answer
				}
				if tt.reason != "" {
					require.Equal(t, "/ "+tt.reason, receive(t, left))
				}
				if how == leaveSession {
					require.Equal(t, "1/b,", p.next())
					require.Equal(t, "closed", p.next())
					require.Equal(t, "/b server namespace disconnect", receive(t, bLeft))
					require.Equal(t, "forced close", s.ses.conn.CloseReason())
				} else {
					p.send("0/none,")
					require.Contains(t, p.next(), "Invalid namespace", "the session goes on")
				}
				f.idle()
				left.none(t)
				require.Zero(t, later.Load(), "a callback after the recorded end")
				require.False(t, s.Connected())
				require.NoError(t, end(s), "on a socket that has ended")
				f.settled(s.ses)
				return true
			}
			t.Run(fmt.Sprintf("%s closes=%t", tt.name, how == leaveSession), func(t *testing.T) {
				overTransports(t, func(t *testing.T, tr transport.Transport) {
					if tt.timeout == 0 {
						require.True(t, run(t, tr, time.Hour))
						return
					}
					atDeadline(t, tt.timeout, func(t *testing.T, timeout time.Duration) bool { return run(t, tr, timeout) })
				})
			})
		}
	}

	// The client leaves while the callback runs, and a recorded Close does not wait for its return.
	for _, in := range []string{"middleware", "OnConnect"} {
		t.Run("closes during "+in, func(t *testing.T) {
			f := start(t, Options{ConnectTimeout: time.Hour})
			h := newHold(t)
			if in == "middleware" {
				f.use(f.namespace("/"), h.middleware)
			} else {
				f.onConnect(f.namespace("/"), h.run)
			}
			p := f.dial(nil)
			p.send("0")
			s := h.next()
			require.NoError(t, s.Close())
			p.send("1")
			receive(t, s.ses.done)
			require.Equal(t, "closed", p.next())
			f.endedFor(s, leftFirst)
			h.let(nil)
			f.settled(s.ses)
		})
	}

	// A session that closes for a replaced task gives the new CONNECT no answer.
	t.Run("closes and is replaced", func(t *testing.T) {
		f := start(t, Options{ConnectTimeout: time.Hour})
		h := newHold(t)
		f.use(f.namespace("/"), h.middleware)
		p := f.dial(nil)
		p.send("0")
		s := h.next()
		require.NoError(t, s.Close())
		p.send("0")
		require.Equal(t, "closed", p.next())
		f.endedFor(s, leftFirst)
		h.let(nil)
		f.settled(s.ses)
	})
}

func TestHeldPackets(t *testing.T) {
	send := func(s *Socket, text string, attachments ...[]byte) error {
		return s.SendPacket(bg, event(text, attachments...))
	}
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		f := start(t, Options{ConnectTimeout: time.Hour})
		n := f.namespace("/")
		reject := make(chan error, 1)
		sockets := make(chan *Socket, 2)
		f.use(n, func(_ context.Context, s *Socket, _ json.RawMessage) error { return send(s, `["middleware"]`) })
		f.onConnect(n, func(_ context.Context, s *Socket) error {
			sockets <- s
			for i := range 3 {
				if err := send(s, fmt.Sprintf(`["n",%d]`, i)); err != nil {
					return err
				}
			}
			file := []byte("file")
			err := send(s, `["file",{"_placeholder":true,"num":0}]`, file)
			file[0] = 'X' // the socket holds a copy
			return errors.Join(err, <-reject)
		})
		p := f.dial(tr)
		p.send("0")
		s := receive(t, sockets)
		// Another goroutine sends too, before and after the ack.
		sent := make(chan error, 1)
		go func() {
			for i := range 100 {
				if err := send(s, fmt.Sprintf(`["other",%d]`, i)); err != nil {
					sent <- err
					return
				}
			}
			sent <- nil
		}()
		reject <- nil
		ackedID(t, "0", p.next())
		require.Equal(t, `2["middleware"]`, p.next())
		var own, other []string
		for range 104 {
			got := p.next()
			if strings.HasPrefix(got, `2["other"`) {
				other = append(other, got)
			} else {
				own = append(own, got)
			}
		}
		require.NoError(t, receive(t, sent))
		require.Equal(t, []string{`2["n",0]`, `2["n",1]`, `2["n",2]`, `51-["file",{"_placeholder":true,"num":0}]+file`}, own)
		for i, got := range other {
			require.Equal(t, fmt.Sprintf(`2["other",%d]`, i), got)
		}
		f.holdsNothing(s)

		p.send("1")
		p.send("0")
		s = receive(t, sockets)
		reject <- errors.New("rejected")
		require.Equal(t, `4{"message":"rejected"}`, p.next())
		require.ErrorIs(t, send(s, `["late"]`), ErrSocketClosed)
		p.send("0/none,")
		require.Contains(t, p.next(), "Invalid namespace", "a packet of the rejected socket arrived")
		f.holdsNothing(s)
		f.settled(s.ses)
	})
}

func TestOnDisconnect(t *testing.T) {
	// It runs under no lock and can use the socket and the server.
	t.Run("calls", func(t *testing.T) {
		f := start(t, Options{}, func(h http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				h.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), contextKey{}, "value")))
			})
		})
		n := f.namespace("/")
		result := make(chan error, 1)
		require.NoError(t, n.OnDisconnect(func(ctx context.Context, s *Socket, _ string) {
			var err error
			if ctx.Err() != nil || ctx.Value(contextKey{}) != "value" {
				err = errors.New("wrong context")
			}
			if got := s.SendPacket(ctx, event(`["x"]`)); !errors.Is(got, ErrSocketClosed) {
				err = fmt.Errorf("SendPacket: %v", got)
			}
			result <- errors.Join(err, s.Disconnect(), f.srv.Close())
		}))
		s := f.connect(f.dial(nil), "/")
		require.NoError(t, s.Disconnect())
		require.NoError(t, receive(t, result))
	})

	// It runs once, whatever ends the socket at the same time.
	t.Run("once", func(t *testing.T) {
		overTransports(t, func(t *testing.T, tr transport.Transport) {
			f := start(t, Options{})
			n := f.namespace("/")
			left := f.onDisconnect(n)
			for range 20 {
				p := f.dial(tr)
				s := f.connect(p, "/")
				var wg sync.WaitGroup
				for _, end := range []func(){
					func() { _ = s.Disconnect() }, func() { _ = s.Disconnect() },
					func() { p.send("1") }, func() { s.ses.end(reasonShutdown) },
				} {
					wg.Go(end)
				}
				wg.Wait()
				receive(t, left)
				f.idle()
				left.none(t)
			}
		})
	})

	// Without OnConnect it belongs to the CONNECT ack.
	t.Run("without OnConnect", func(t *testing.T) {
		f := start(t, Options{ConnectTimeout: time.Hour})
		n := f.namespace("/")
		h := newHold(t)
		f.use(n, h.middleware)
		left := f.onDisconnect(n)
		p := f.dial(nil)
		p.send("0")
		s := h.next()
		// The end comes after the last middleware and before the ack.
		unlock := f.lock(&s.mu)
		h.let(nil)
		f.waitStack("(*Socket).advance(")
		s.finish(leftFirst, nil)
		unlock()
		f.idle()
		left.none(t)
		p.send("0")
		h.next()
		h.let(nil)
		ackedID(t, "0", p.next())
		p.send("1")
		require.Equal(t, "/ "+leftFirst, receive(t, left))
	})

	t.Run("server end", func(t *testing.T) {
		for _, wait := range []bool{true, false} {
			t.Run(fmt.Sprintf("waits=%t", wait), func(t *testing.T) {
				f := start(t, Options{})
				n := f.namespace("/")
				entered, release := make(chan string, 1), make(chan struct{})
				require.NoError(t, n.OnDisconnect(func(_ context.Context, _ *Socket, reason string) {
					entered <- reason
					<-release
				}))
				f.connect(f.dial(nil), "/")
				if !wait {
					require.NoError(t, f.srv.Close())
					require.Equal(t, "server shutting down", receive(t, entered))
					close(release)
					return
				}
				done := make(chan error, 1)
				go func() { done <- f.srv.Shutdown(bg) }()
				require.Equal(t, "server shutting down", receive(t, entered))
				f.waited()
				select {
				case err := <-done:
					t.Fatalf("Shutdown returned %v while OnDisconnect runs", err)
				default:
				}
				close(release)
				require.NoError(t, receive(t, done))
			})
		}
	})
}

// TestHeartbeatWhileBlocked: the reader handles the PONGs and the packets of the client
// while callbacks block, also after their deadline. The server sends the next PING only
// after it has read the PONG for the last one, so the test counts PINGs and does not depend
// on the speed of the machine.
func TestHeartbeatWhileBlocked(t *testing.T) {
	const beats = 5
	engine := engineio.Options{PingInterval: 10 * time.Millisecond, PingTimeout: time.Hour}
	options := func(timeout time.Duration) Options { return Options{ConnectTimeout: timeout, Engine: engine} }
	block := map[string]func(f *fixture, h *hold, n *Namespace){
		"middleware": func(f *fixture, h *hold, n *Namespace) { f.use(n, h.middleware) },
		"OnConnect":  func(f *fixture, h *hold, n *Namespace) { f.onConnect(n, h.run) },
	}
	// Each run reports false when not all four callbacks block: the deadline of a task was
	// before its OnConnect started. The case then starts again with more time.
	for name, register := range block {
		overPolling := func(t *testing.T, timeout time.Duration) bool {
			f := start(t, options(timeout))
			h := newHold(t)
			p := f.poller()
			for i := range 4 {
				register(f, h, f.namespace(fmt.Sprintf("/%d", i)))
				p.post(fmt.Sprintf("40/%d,", i))
			}
			answers, pings := 0, 0
			for limit := time.Now().Add(timeout + waitFor); answers < 4 || pings < beats; {
				require.True(t, time.Now().Before(limit), "%d answers and %d PINGs", answers, pings)
				for _, m := range p.raw() {
					if m == "2" {
						pings++
						require.Equal(t, http.StatusOK, p.post("3"))
					} else {
						require.Contains(t, m, deadlineError)
						answers++
					}
				}
			}
			ses := f.session(p.sid)
			if f.blocked(ses, h) < 4 {
				return false
			}
			// After the deadline, and they block still: the reader went on beside them.
			for pings = 0; pings < beats; {
				for _, m := range p.raw() {
					require.Equal(t, "2", m)
					pings++
					require.Equal(t, http.StatusOK, p.post("3"))
				}
			}
			f.slots(ses, 4, 0)
			return true
		}
		overWebsocket := func(t *testing.T, timeout time.Duration) bool {
			f, g := startGated(t, options(timeout))
			h := newHold(t)
			p := f.dial(nil)
			for i := range 4 {
				register(f, h, f.namespace(fmt.Sprintf("/%d", i)))
				p.send(fmt.Sprintf("0/%d,", i))
			}
			for range 4 {
				require.Contains(t, p.next(), deadlineError)
			}
			ses := f.session(p.conn.ID())
			if f.blocked(ses, h) < 4 {
				return false
			}
			read := g.read.Load()
			const pong = 7 // the packet, 2 bytes of header and 4 of the mask
			require.Eventually(t, func() bool { return g.read.Load() >= read+beats*pong }, waitFor, time.Millisecond)
			f.slots(ses, 4, 0)
			return true
		}
		t.Run(name, func(t *testing.T) {
			for over, run := range map[string]func(*testing.T, time.Duration) bool{"polling": overPolling, "websocket": overWebsocket} {
				t.Run(over, func(t *testing.T) {
					atDeadline(t, 250*time.Millisecond, run)
				})
			}
		})
	}

	t.Run("OnDisconnect", func(t *testing.T) {
		f := start(t, options(time.Hour))
		n := f.namespace("/")
		entered, release := make(chan struct{}), make(chan struct{})
		require.NoError(t, n.OnDisconnect(func(context.Context, *Socket, string) { close(entered); <-release }))
		defer close(release)
		p := f.poller()
		f.waitStack("(*Session).ping(") // the PING waits for a poll and precedes the CONNECT ack
		f.join(p)
		p.post("41")
		receive(t, entered)
		for pings := 0; pings < beats; pings++ {
			require.Equal(t, []string{"2"}, p.raw())
			require.Equal(t, http.StatusOK, p.post("3"))
		}
	})
}

// TestFactoryMiddleware: what an adapter factory registers on the namespace that it receives
// is in force for the first CONNECT, and gone when the factory fails.
func TestFactoryMiddleware(t *testing.T) {
	var built atomic.Int32
	var calls sync.Map
	note := func(name string) {
		n, _ := calls.LoadOrStore(name, new(atomic.Int32))
		n.(*atomic.Int32).Add(1)
	}
	count := func(name string) int32 {
		n, ok := calls.Load(name)
		if !ok {
			return 0
		}
		return n.(*atomic.Int32).Load()
	}
	fail := errors.New("no broker")
	factory := func(ctx context.Context, n *Namespace) (Adapter, error) {
		try := fmt.Sprint(built.Add(1))
		err := errors.Join(
			n.Use(func(context.Context, *Socket, json.RawMessage) error { note("middleware " + try); return nil }),
			n.OnConnect(func(context.Context, *Socket) error { note("OnConnect " + try); return nil }),
			n.OnDisconnect(func(context.Context, *Socket, string) { note("OnDisconnect " + try) }),
		)
		if err != nil {
			return nil, err
		}
		if try == "1" {
			return nil, fail
		}
		return memoryAdapterFactory(ctx, n)
	}
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		built.Store(0)
		calls.Clear()
		f := start(t, Options{Adapter: factory})
		_, err := f.srv.Namespace(bg, "/")
		require.ErrorIs(t, err, fail)
		p := f.dial(tr)
		p.send("0")
		require.Contains(t, p.next(), "Invalid namespace")
		f.namespace("/")
		f.connect(p, "/")
		p.send("1")
		p.send("0/none,")
		require.Contains(t, p.next(), "Invalid namespace")
		f.idle()
		for _, name := range []string{"middleware ", "OnConnect ", "OnDisconnect "} {
			require.Zero(t, count(name+"1"), name)
			require.EqualValues(t, 1, count(name+"2"), name)
		}
	})
}
