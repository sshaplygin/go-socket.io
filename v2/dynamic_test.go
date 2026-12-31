package socketio

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/parser"
)

const (
	unknownError  = `{"message":"Invalid namespace"}`
	internalError = `{"message":"internal error"}`
)

func (f *fixture) rule(d DynamicNamespace) {
	f.t.Helper()
	require.NoError(f.t, f.srv.NamespaceFunc(d))
}

// under returns a Match for the names that begin with prefix.
func under(prefix string) func(context.Context, string, Handshake) bool {
	return func(_ context.Context, name string, _ Handshake) bool { return strings.HasPrefix(name, prefix) }
}

// uses returns how often the child called name is in use and whether its time runs. ok is false when
// there is no such child.
func (f *fixture) uses(name string) (users int, idle, ok bool) {
	f.srv.mu.Lock()
	defer f.srv.mu.Unlock()
	c := f.srv.namespaces[name]
	if c == nil || c.child == nil {
		return 0, false, false
	}
	return c.child.users, c.child.timer != nil, true
}

func (f *fixture) used(name string, users int) {
	f.t.Helper()
	require.Eventually(f.t, func() bool { n, _, _ := f.uses(name); return n == users }, waitFor, time.Millisecond, "%s: %d uses", name, users)
}

// gone waits until the child called name is removed and its adapter closed.
func (f *fixture) gone(name string) {
	f.t.Helper()
	require.Eventually(f.t, func() bool { _, _, ok := f.uses(name); return !ok }, waitFor, time.Millisecond, "%s is still registered", name)
	receive(f.t, f.srv.removals.returned())
}

// children returns the names of DynamicNamespaces.
func (f *fixture) children(pattern string) []string {
	names := []string{}
	for _, n := range f.srv.DynamicNamespaces(pattern) {
		names = append(names, n.Name())
	}
	return names
}

func (f *fixture) counted(pattern string) int {
	f.srv.mu.Lock()
	defer f.srv.mu.Unlock()
	for _, r := range f.srv.dynamic() {
		if r.Pattern == pattern {
			return r.children
		}
	}
	return -1
}

// infos returns the SocketInfo of each call of hook, without the IDs that no test knows.
func (o *observer) infos(hook string) (lines []string) {
	for _, c := range o.find(hook) {
		i := of[SocketInfo](c)
		line := fmt.Sprintf("%s pattern=%q socket=%t", i.Namespace, i.Pattern, i.SocketID != "")
		if err := of[error](c); err != nil {
			line += " " + err.Error()
		}
		lines = append(lines, line)
	}
	return lines
}

// closes counts the adapters of each namespace that were built and closed.
type closes struct {
	mu     sync.Mutex
	built  map[string]int
	closed map[string]int
	close  func(name string) error // nil returns nil
}

type closingAdapter struct {
	*memoryAdapter
	c    *closes
	name string
	once atomic.Bool
}

func (a *closingAdapter) Close() error {
	if a.once.Swap(true) {
		panic("an adapter is closed twice")
	}
	a.memoryAdapter.mu.Lock()
	members := len(a.memoryAdapter.sids)
	a.memoryAdapter.mu.Unlock()
	if members > 0 {
		panic("an adapter is closed before the last DelAll")
	}
	a.c.mu.Lock()
	a.c.closed[a.name]++
	a.c.mu.Unlock()
	if a.c.close != nil {
		return a.c.close(a.name)
	}
	return nil
}

func newCloses() *closes { return &closes{built: map[string]int{}, closed: map[string]int{}} }

func (c *closes) factory(_ context.Context, n *Namespace) (Adapter, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.built[n.name]++
	return &closingAdapter{memoryAdapter: newMemoryAdapter(n.LocalSockets()), c: c, name: n.name}, nil
}

func (c *closes) of(name string) (built, closed int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.built[name], c.closed[name]
}

func TestDynamicNamespaces(t *testing.T) {
	never := func(context.Context, string, Handshake) bool { return false }

	t.Run("registration", func(t *testing.T) {
		f := start(t, Options{})
		require.ErrorContains(t, f.srv.NamespaceFunc(DynamicNamespace{Match: never}), "Pattern")
		require.ErrorContains(t, f.srv.NamespaceFunc(DynamicNamespace{Pattern: "a"}), "Match")
		require.ErrorContains(t, f.srv.NamespaceFunc(DynamicNamespace{Pattern: "a", Match: never, Max: -1}), "Max")
		f.rule(DynamicNamespace{Pattern: "a", Match: never})
		require.ErrorContains(t, f.srv.NamespaceFunc(DynamicNamespace{Pattern: "a", Match: never}), "already registered")
		require.Equal(t, 1000, f.srv.dynamic()[0].Max)
		require.Equal(t, time.Minute, f.srv.dynamic()[0].Idle)
		require.Empty(t, f.srv.DynamicNamespaces("a"))
		require.Empty(t, f.srv.DynamicNamespaces("b"))
		require.Empty(t, f.namespace("/").Pattern())
		require.NoError(t, f.srv.Close())
		require.ErrorIs(t, f.srv.NamespaceFunc(DynamicNamespace{Pattern: "b", Match: never}), ErrNamespaceClosed)
		require.ErrorIs(t, new(Server).NamespaceFunc(DynamicNamespace{Pattern: "b", Match: never}), ErrNamespaceClosed)
		require.Nil(t, new(Server).DynamicNamespaces("a"))
		require.Empty(t, (*Namespace)(nil).Pattern())
	})

	t.Run("order", func(t *testing.T) {
		o := &observer{}
		opts := Options{}
		o.watch(&opts)
		f := start(t, opts)
		seen := watchServer(t, f.srv, false)
		var asked []string
		asks := func(rule, prefix string) func(context.Context, string, Handshake) bool {
			return func(ctx context.Context, name string, h Handshake) bool {
				_, deadline := ctx.Deadline()
				asked = append(asked, fmt.Sprintf("%s %s %s %s %t %v", rule, name, string(h.Auth), h.Headers.Get("X-Test"),
					deadline, ctx.Value(startKey("ConnectStart")) != nil))
				return strings.HasPrefix(name, prefix)
			}
		}
		var auths []string
		var handshakes []Handshake
		f.rule(DynamicNamespace{Pattern: "first", Match: asks("first", "/a/"), Setup: func(_ context.Context, n *Namespace) error {
			require.Equal(t, "first", n.Pattern())
			_, err := news.EmitTo(bg, n.To(), "early")
			require.ErrorIs(t, err, errNotRegistered)
			return n.Use(func(_ context.Context, s *Socket, auth json.RawMessage) error {
				auths, handshakes = append(auths, string(auth)), append(handshakes, s.Handshake())
				return nil
			})
		}})
		f.rule(DynamicNamespace{Pattern: "second", Match: asks("second", "/a")})
		f.namespace("/a/own")

		// Between two CONNECTs the test waits for the task of the first one, whose ConnectEnd follows the
		// answer.
		p := f.dial(nil)
		f.connect(p, "/a/own")
		f.idle()
		require.Empty(t, asked, "a registered namespace wins")
		p.send(`0/a/1,{"t":1}`)
		ackedID(t, "0/a/1,", p.next())
		f.idle()
		p.send("0/a2,")
		ackedID(t, "0/a2,", p.next())
		f.idle()
		p.send(`0/b{"t":2}`) // no comma: the credentials are a part of the name
		require.Equal(t, `4/b{"t":2},`+unknownError, p.next())
		f.idle()
		other := f.dial(nil)
		f.connect(other, "/a/1") // exists
		f.idle()
		require.Equal(t, []string{
			`first /a/1 {"t":1} yes true true`,
			`first /a2  yes true true`, `second /a2  yes true true`,
			`first /b{"t":2}  yes true true`, `second /b{"t":2}  yes true true`,
		}, asked)
		require.Equal(t, []string{`{"t":1}`, ""}, auths)
		require.Equal(t, `{"t":1}`, string(handshakes[0].Auth))
		require.Equal(t, []string{"/a/1"}, f.children("first"))
		require.Equal(t, []string{"/a2"}, f.children("second"))
		require.Same(t, f.socket(f.session(p.conn.ID()), "/a2").nsp, f.srv.DynamicNamespaces("second")[0])
		require.Equal(t, []string{"WARN socketio: unhandled error nsp=/b{... err=Invalid namespace"}, f.log.all())
		require.Equal(t, []string{
			`/a/own pattern="" socket=true`, `/a/1 pattern="" socket=false`, `/a2 pattern="" socket=false`,
			`/b{... pattern="" socket=false`, `/a/1 pattern="first" socket=true`,
		}, o.infos("ConnectStart"))
		require.Equal(t, []string{
			`/a/own pattern="" socket=true`, `/a/1 pattern="first" socket=true`, `/a2 pattern="second" socket=true`,
			`/b{... pattern="" socket=false Invalid namespace`, `/a/1 pattern="first" socket=true`,
		}, o.infos("ConnectEnd"))
		var created []string
		for _, s := range seen.list() {
			if s.Kind == ObserveNamespaceCreated {
				created = append(created, s.Info.Namespace+" "+s.Info.Pattern)
			}
		}
		require.Equal(t, []string{"/a/own ", "/a/1 first", "/a2 second"}, created)

		// A broadcast to all children of a rule.
		for _, n := range f.srv.DynamicNamespaces("first") {
			result, err := news.EmitTo(bg, n.To(), "x")
			require.NoError(t, err)
			require.Equal(t, 2, result.LocalRecipients)
			require.Equal(t, `2/a/1,["news","x"]`, p.next())
			require.Equal(t, `2/a/1,["news","x"]`, other.next())
		}
		require.Equal(t, "first", of[BroadcastInfo](o.find("BroadcastStart")[0]).Pattern)
		require.Equal(t, "first", of[EmitInfo](o.find("MessageQueued")[0]).Socket.Pattern)
		require.NoError(t, f.srv.Shutdown(bg))
		o.balanced(t)
	})

	t.Run("one creation", func(t *testing.T) {
		const clients = 16
		c := newCloses()
		f := start(t, Options{Adapter: c.factory})
		var setups, matched atomic.Int32
		all := make(chan struct{})
		f.rule(DynamicNamespace{
			Pattern: "p", Max: 1,
			Match: func(context.Context, string, Handshake) bool {
				if matched.Add(1) == clients {
					close(all)
				}
				<-all
				return true
			},
			Setup: func(context.Context, *Namespace) error { setups.Add(1); return nil },
		})
		peers := make([]*peer, clients)
		for i := range peers {
			peers[i] = f.dial(nil)
			peers[i].send("0/x,")
		}
		for _, p := range peers {
			ackedID(t, "0/x,", p.next())
		}
		f.idle() // a client can have its ack before the socket counts
		built, _ := c.of("/x")
		require.Equal(t, 1, built)
		require.EqualValues(t, 1, setups.Load())
		require.Equal(t, []NamespaceInfo{{Name: "/x", Sockets: clients}}, f.srv.Namespaces())
		f.used("/x", clients)
	})

	// The heartbeat and the other namespaces go on, and the client is answered at the deadline.
	for _, blocks := range []string{"Match", "Setup"} {
		run := func(t *testing.T, timeout time.Duration) bool {
			o := &observer{}
			opts := Options{ConnectTimeout: timeout}
			o.watch(&opts)
			opts.Engine.PingInterval, opts.Engine.PingTimeout = 10*time.Millisecond, time.Hour
			f := start(t, opts)
			entered, release := make(chan struct{}, 8), make(chan struct{})
			goOn := sync.OnceFunc(func() { close(release) })
			defer goOn()
			block := func(ctx context.Context) {
				entered <- struct{}{}
				if blocks == "Match" {
					<-ctx.Done()
				}
				<-release
			}
			d := DynamicNamespace{Pattern: "p", Match: under("/x")}
			if blocks == "Match" {
				d.Match = func(ctx context.Context, _ string, _ Handshake) bool { block(ctx); return true }
			} else {
				d.Setup = func(ctx context.Context, _ *Namespace) error { block(ctx); return nil }
			}
			n := f.namespace("/")
			require.NoError(t, NewAckEvent[struct{}, string]("ask").Handle(n, func(context.Context, *Socket, struct{}) (string, error) { return "yes", nil }))
			f.rule(d)
			p := f.poller()
			p.post("40")
			ackedID(t, "40", p.poll()[0]) // an event before it is dropped
			f.idle()
			p.post("40/x,")
			require.Eventually(t, func() bool { return len(entered) > 0 || len(o.find("ConnectEnd")) == 2 }, waitFor, time.Millisecond)
			if len(entered) == 0 {
				return false // the deadline came before Setup
			}
			p.post(`420["ask"]`)
			var got []string
			for pings, limit := 0, time.Now().Add(waitFor); pings < 5 || len(got) < 2; {
				require.True(t, time.Now().Before(limit), "%d pings, %q", pings, got)
				for _, m := range p.raw() {
					if m == "2" {
						pings++
						require.Equal(t, http.StatusOK, p.post("3"))
						continue
					}
					got = append(got, m)
				}
			}
			require.Contains(t, got, `430[null,"yes"]`)
			require.Contains(t, got, `44/x,`+deadlineError)
			ses := f.session(p.sid)
			if blocks == "Match" {
				f.slots(ses, 1, 0) // it keeps its slot
			} else {
				f.slots(ses, 0, 0) // the creation goes on without the CONNECT
				require.Equal(t, 1, f.counted("p"))
			}
			goOn()
			f.settled(ses)
			end := o.wait(t, "ConnectEnd", 2)[1]
			err := of[error](end)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			if blocks == "Match" {
				require.ErrorIs(t, err, ErrUnknownNamespace)
				require.Empty(t, of[SocketInfo](end).Pattern)
				require.Empty(t, f.children("p"))
				return true
			}
			require.NotErrorIs(t, err, ErrUnknownNamespace)
			require.Equal(t, "p", of[SocketInfo](end).Pattern)
			require.Eventually(t, func() bool { return len(f.children("p")) == 1 }, waitFor, time.Millisecond)
			users, idle, _ := f.uses("/x")
			require.Zero(t, users)
			require.True(t, idle, "the time of a child without a client runs")
			return true
		}
		t.Run("blocked "+blocks, func(t *testing.T) { atDeadline(t, 50*time.Millisecond, run) })
	}

	t.Run("refusals", func(t *testing.T) {
		o := &observer{}
		failure := errors.New("no database")
		var step atomic.Int32
		opts := Options{Adapter: func(ctx context.Context, n *Namespace) (Adapter, error) {
			if step.Load() == 2 {
				return nil, errors.New("no broker")
			}
			return MemoryAdapter(ctx, n)
		}}
		o.watch(&opts)
		f := start(t, opts)
		seen := watchServer(t, f.srv, false)
		f.rule(DynamicNamespace{
			Pattern: "p", Max: 1,
			Match: func(_ context.Context, name string, _ Handshake) bool {
				if name == "/exit" {
					runtime.Goexit()
				}
				return strings.HasPrefix(name, "/x")
			},
			Setup: func(context.Context, *Namespace) error {
				switch step.Load() {
				case 0:
					return failure
				case 1:
					runtime.Goexit()
				}
				return nil
			},
		})
		p := f.dial(nil)
		refused := func(name, message, record string) {
			t.Helper()
			before := len(f.log.all())
			p.send("0" + name + ",")
			require.Equal(t, "4"+name+","+message, p.next())
			f.settled(f.session(p.conn.ID()))
			require.Equal(t, []string{"WARN socketio: unhandled error nsp=" + name + " err=" + record}, f.log.all()[before:])
			ends := o.find("ConnectEnd")
			require.Equal(t, record, of[error](ends[len(ends)-1]).Error())
		}
		refused("/y", unknownError, "Invalid namespace")
		refused("/exit", unknownError, "Invalid namespace: the callback ended its goroutine")
		refused("/x", internalError, `socketio: namespace "/x": no database`)
		ends := o.find("ConnectEnd")
		require.ErrorIs(t, of[error](ends[2]), failure)
		require.Equal(t, "p", of[SocketInfo](ends[2]).Pattern)
		step.Store(1)
		refused("/x", internalError, `socketio: namespace "/x": the Setup of the dynamic namespace ended its goroutine`)
		step.Store(2)
		refused("/x", internalError, `socketio: namespace "/x": no broker`)
		require.Zero(t, f.counted("p"))
		require.Empty(t, f.srv.Namespaces())
		require.Empty(t, seen.list())
		step.Store(3)
		f.connect(p, "/x")
		f.idle() // its ConnectEnd comes before that of the next one
		refused("/x2", unknownError, `Invalid namespace: the dynamic namespace "p" has 1 children`)
		ends = o.find("ConnectEnd")
		require.ErrorIs(t, of[error](ends[len(ends)-1]), ErrUnknownNamespace)
		require.Equal(t, "p", of[SocketInfo](ends[len(ends)-1]).Pattern)
		require.NoError(t, f.srv.Shutdown(bg))
		o.balanced(t)
	})

	// A Setup that fails when no CONNECT waits any more has its record too.
	t.Run("late failure", func(t *testing.T) {
		f := start(t, Options{ConnectTimeout: time.Hour})
		entered, release := make(chan struct{}), make(chan struct{})
		f.rule(DynamicNamespace{Pattern: "p", Match: under("/x"), Setup: func(context.Context, *Namespace) error {
			close(entered)
			<-release
			return errors.New("late")
		}})
		p := f.dial(nil)
		p.send("0/x,")
		receive(t, entered)
		p.send("1/x,")
		f.used("/x", 0)
		close(release)
		require.Eventually(t, func() bool { return len(f.log.all()) == 1 }, waitFor, time.Millisecond)
		require.Equal(t, []string{`WARN socketio: unhandled error nsp=/x err=socketio: namespace "/x": late`}, f.log.all())
		require.Zero(t, f.counted("p"))
	})

	// One failure has at least one record, whatever the CONNECTs that wait for it do meanwhile. Setup
	// fails when the test says so.
	failing := func(t *testing.T, opts Options) (f *fixture, entered chan struct{}, fail func()) {
		f = start(t, opts)
		entered, release := make(chan struct{}), make(chan struct{})
		goOn := sync.OnceFunc(func() { close(release) })
		t.Cleanup(goOn)
		f.rule(DynamicNamespace{Pattern: "p", Match: under("/x"), Setup: func(context.Context, *Namespace) error {
			close(entered)
			<-release
			return errors.New("no database")
		}})
		return f, entered, func() {
			t.Helper()
			goOn()
			require.Eventually(t, func() bool { return f.counted("p") == 0 }, waitFor, time.Millisecond)
		}
	}
	record := []string{`WARN socketio: unhandled error nsp=/x err=socketio: namespace "/x": no database`}

	// The application waits for the namespace too. It does not count towards Max any more.
	t.Run("failure of a permanent child", func(t *testing.T) {
		f, entered, fail := failing(t, Options{ConnectTimeout: time.Hour})
		p := f.dial(nil)
		p.send("0/x,")
		receive(t, entered)
		result := make(chan error, 1)
		go func() { _, err := f.srv.Namespace(bg, "/x"); result <- err }()
		require.Eventually(t, func() bool { return f.counted("p") == 0 }, waitFor, time.Millisecond)
		p.send("1/x,")
		f.used("/x", 0)
		fail()
		require.ErrorContains(t, receive(t, result), "no database")
		require.Zero(t, f.counted("p"))
		require.Eventually(t, func() bool { return len(f.log.all()) > 0 }, waitFor, time.Millisecond)
		require.Equal(t, record, f.log.all())
	})

	// The CONNECT has its answer, and its hook runs when Setup fails.
	t.Run("failure during ConnectEnd", func(t *testing.T) {
		atDeadline(t, 50*time.Millisecond, func(t *testing.T, timeout time.Duration) bool {
			ended, leave := make(chan error, 1), make(chan struct{})
			goOn := sync.OnceFunc(func() { close(leave) })
			defer goOn()
			f, entered, fail := failing(t, Options{ConnectTimeout: timeout, Hooks: &Hooks{
				ConnectEnd: func(_ context.Context, _ SocketInfo, err error, _ time.Duration) { ended <- err; <-leave },
			}})
			p := f.dial(nil)
			p.send("0/x,")
			require.Equal(t, "4/x,"+deadlineError, p.next())
			require.ErrorIs(t, receive(t, ended), context.DeadlineExceeded)
			if f.counted("p") == 0 {
				return false // the deadline came before Setup
			}
			receive(t, entered)
			fail()
			require.Eventually(t, func() bool { return len(f.log.all()) > 0 }, waitFor, time.Millisecond, "a record while the hook runs")
			goOn()
			f.idle()
			require.Equal(t, record, f.log.all())
			return true
		})
	})

	// The time of the CONNECT is over, and Setup fails before the task has ended the search.
	t.Run("failure at the deadline", func(t *testing.T) {
		atDeadline(t, 50*time.Millisecond, func(t *testing.T, timeout time.Duration) bool {
			f, entered, fail := failing(t, Options{ConnectTimeout: timeout})
			p := f.dial(nil)
			p.send("0/x,")
			require.Eventually(t, func() bool { return isClosed(entered) || len(p.packets) > 0 }, waitFor, time.Millisecond)
			ses := f.session(p.conn.ID())
			unlock := f.lock(&ses.mu)
			if len(ses.searches) == 0 {
				unlock()
				return false // the deadline came before the test
			}
			f.waitStack("(*connectTask).create(", "(*session).rejectSearch(")
			fail()
			unlock()
			require.Equal(t, "4/x,"+deadlineError, p.next())
			f.idle()
			require.Equal(t, record, f.log.all())
			return true
		})
	})

	// Of two CONNECTs one has left, and the other one has the record.
	t.Run("failure for one of two", func(t *testing.T) {
		f, entered, fail := failing(t, Options{ConnectTimeout: time.Hour})
		p, other := f.dial(nil), f.dial(nil)
		p.send("0/x,")
		receive(t, entered)
		other.send("0/x,")
		f.used("/x", 2)
		p.send("1/x,")
		f.used("/x", 1)
		fail()
		require.Equal(t, "4/x,"+internalError, other.next())
		f.idle()
		require.Equal(t, record, f.log.all())
	})

	// A client that leaves out the comma has its credentials in the name. Nobody gets them when the
	// namespace was not created, in the text of the error either, however the name is matched.
	t.Run("credentials in the name", func(t *testing.T) {
		const packet, shown = `0/room/1{"token":"SECRET"}`, `/room/1{...`
		failure := errors.New("down")
		for name, fail := range map[string]struct{ setup, factory func() error }{
			"Setup":   {setup: func() error { return failure }},
			"factory": {factory: func() error { return failure }},
		} {
			serve := func(t *testing.T, before func()) (*fixture, *observer) {
				o := &observer{}
				opts := Options{ConnectTimeout: time.Hour, Adapter: func(ctx context.Context, n *Namespace) (Adapter, error) {
					if fail.factory != nil {
						before()
						return nil, fail.factory()
					}
					return MemoryAdapter(ctx, n)
				}}
				o.watch(&opts)
				f := start(t, opts)
				f.rule(DynamicNamespace{Pattern: "p", Match: under("/room/"), Setup: func(context.Context, *Namespace) error {
					if fail.setup != nil {
						before()
						return fail.setup()
					}
					return nil
				}})
				return f, o
			}
			records := []string{`WARN socketio: unhandled error nsp=` + shown + ` err=socketio: namespace "` + shown + `": down`}

			t.Run(name, func(t *testing.T) {
				f, o := serve(t, func() {})
				p := f.dial(nil)
				p.send(packet)
				require.Equal(t, `4/room/1{"token":"SECRET"},`+internalError, p.next())
				f.settled(f.session(p.conn.ID()))
				require.Equal(t, records, f.log.all())
				require.Equal(t, []string{shown + ` pattern="" socket=false`}, o.infos("ConnectStart"))
				require.Equal(t, []string{shown + ` pattern="p" socket=false socketio: namespace "` + shown + `": down`}, o.infos("ConnectEnd"))
				require.ErrorIs(t, of[error](o.find("ConnectEnd")[0]), failure)
			})
			t.Run(name+" without a CONNECT", func(t *testing.T) {
				entered, release := make(chan struct{}), make(chan struct{})
				f, _ := serve(t, func() { close(entered); <-release })
				p := f.dial(nil)
				p.send(packet)
				receive(t, entered)
				f.session(p.conn.ID()).end(reasonTransportClose)
				receive(t, f.srv.userCode.returned())
				close(release)
				require.Eventually(t, func() bool { return len(f.log.all()) > 0 }, waitFor, time.Millisecond)
				require.Equal(t, records, f.log.all())
			})
		}

		// Shutdown returns the error of an adapter that came too late.
		t.Run("late adapter", func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			a := &watchedAdapter{closing: func() error { return failure }}
			f := start(t, Options{ConnectTimeout: time.Hour, Adapter: func(ctx context.Context, n *Namespace) (Adapter, error) {
				close(entered)
				<-release
				return a.factory(ctx, n)
			}})
			f.rule(DynamicNamespace{Pattern: "p", Match: under("/room/")})
			p := f.dial(nil)
			p.send(packet)
			receive(t, entered)
			f.srv.begin()
			close(release)
			require.EqualError(t, f.srv.Shutdown(bg), `socketio: namespace "`+shown+`": close adapter: down`)
			f.srv.closeErrs = nil // for the cleanup
		})
	})

	t.Run("Max", func(t *testing.T) {
		const places = 10
		f := start(t, Options{})
		var rejects atomic.Bool
		rejects.Store(true)
		f.rule(DynamicNamespace{Pattern: "p", Match: under("/"), Max: places, Setup: func(_ context.Context, n *Namespace) error {
			return n.Use(func(context.Context, *Socket, json.RawMessage) error {
				if rejects.Load() {
					return errors.New("no")
				}
				return nil
			})
		}})
		p := f.dial(nil)
		// A CONNECT that the middleware rejects leaves its child too.
		for i := range 100 {
			p.send(fmt.Sprintf("0/%d,", i))
			want := `{"message":"no"}`
			if i >= places {
				want = unknownError
			}
			require.Equal(t, fmt.Sprintf("4/%d,%s", i, want), p.next())
			require.LessOrEqual(t, len(f.children("p")), places)
		}
		require.Equal(t, places, f.counted("p"))
		rejects.Store(false)
		f.connect(p, "/3") // a child that exists needs no place
		f.settled(f.session(p.conn.ID()))
		f.used("/4", 0)

		// The time of /4 is over.
		f.srv.mu.Lock()
		k := f.srv.namespaces["/4"].child
		f.srv.mu.Unlock()
		f.srv.remove(k, k.turn)
		f.connect(p, "/new")
		require.Equal(t, places, f.counted("p"))
	})

	t.Run("idle", func(t *testing.T) {
		c := newCloses()
		c.close = func(string) error { return errors.New("close failed") }
		f := start(t, Options{Adapter: c.factory})
		seen := watchServer(t, f.srv, false)
		f.rule(DynamicNamespace{Pattern: "p", Match: under("/x"), Idle: time.Millisecond})
		p := f.dial(nil)
		s := f.connect(p, "/x")
		n := s.nsp
		users, idle, _ := f.uses("/x")
		require.Equal(t, 1, users)
		require.False(t, idle)
		p.send("1/x,")
		f.gone("/x")
		built, closed := c.of("/x")
		require.Equal(t, []int{1, 1}, []int{built, closed})
		require.Empty(t, f.srv.Namespaces())
		require.Empty(t, f.srv.DynamicNamespaces("p"))
		require.Zero(t, f.counted("p"))

		// A Namespace that the application has kept.
		require.Equal(t, "p", n.Pattern())
		require.ErrorIs(t, n.Use(func(context.Context, *Socket, json.RawMessage) error { return nil }), ErrNamespaceClosed)
		require.ErrorIs(t, news.Handle(n, func(context.Context, *Socket, string) error { return nil }), ErrNamespaceClosed)
		_, err := news.EmitTo(bg, n.To(), "x")
		require.ErrorIs(t, err, ErrNamespaceClosed)
		_, err = n.Sockets(bg)
		require.ErrorIs(t, err, ErrNamespaceClosed)
		require.Nil(t, n.Commands())

		again := f.connect(p, "/x")
		require.NotSame(t, n, again.nsp)
		names := map[SocketID]string{s.ID(): "s", again.ID(): "again"}
		f.idle() // an observer learns of the socket behind the ack
		require.Equal(t, []string{
			"namespace /x", "connected s /x [s]", "disconnected s /x [s] (client namespace disconnect)", "removed /x",
			"namespace /x", "connected again /x [again]",
		}, seen.take(names))
		receive(t, f.srv.logging.returned())
		require.Equal(t, []string{`WARN socketio: unhandled error nsp=/x err=socketio: namespace "/x": close adapter: close failed`}, f.log.all())
		require.ErrorContains(t, f.srv.Shutdown(bg), "close failed", "of the child that is registered")
		require.Equal(t, 1, strings.Count(f.srv.adapterErrors().Error(), "close failed"))
		built, closed = c.of("/x")
		require.Equal(t, []int{2, 2}, []int{built, closed})
		c.close = nil // for the cleanup
		f.srv.closeErrs = nil
	})

	// What keeps a child in use: a CONNECT that waits for a slot, one whose callbacks run, also after its
	// end, a socket, and an OnDisconnect that has not returned.
	t.Run("in use", func(t *testing.T) {
		f := start(t, Options{MaxConcurrentConnects: 1, ConnectTimeout: time.Hour})
		left, middleware := newHold(t), newHold(t)
		f.rule(DynamicNamespace{Pattern: "p", Match: under("/x"), Idle: time.Nanosecond, Setup: func(_ context.Context, n *Namespace) error {
			return errors.Join(n.OnDisconnect(func(_ context.Context, s *Socket, _ string) {
				_ = left.run(bg, s)
				if _, err := news.EmitTo(bg, n.To(), "left"); err != nil {
					t.Error(err)
				}
			}), n.Use(middleware.middleware))
		}})
		slow := newHold(t)
		f.use(f.namespace("/slow"), slow.middleware)
		p, other := f.dial(nil), f.dial(nil)
		p.send("0/x,")
		s := middleware.next()
		other.send("0/slow,")
		slow.next()
		other.send("0/x,")
		f.used("/x", 2) // it waits for its slot
		p.send("1/x,")  // the middleware runs on
		receive(t, s.Context().Done())
		f.used("/x", 2)
		middleware.let(nil)
		f.used("/x", 1)
		other.send("1/x,") // ends the CONNECT that waits
		f.gone("/x")

		p.send("0/x,")
		s = middleware.next()
		middleware.let(nil)
		ackedID(t, "0/x,", p.next())
		f.used("/x", 1)
		p.send("1/x,")
		require.Same(t, s, left.next())
		f.used("/x", 1)
		_, idle, _ := f.uses("/x")
		require.False(t, idle)
		left.let(nil)
		f.gone("/x")

		// One that was refused, or replaced while it waited, does not count.
		other.send("0/x,")
		other.send("0/x,")
		other.send("1/x,")
		p.send("0/x,")
		middleware.next()
		f.used("/x", 1)
		other.send("0/x,")
		f.used("/x", 2)
		other.send("0/x,")
		other.send("2/x,[\"sync\"]")
		require.Eventually(t, func() bool {
			return slices.Contains(f.log.all(), "DEBUG socketio: packet dropped nsp=/x type=EVENT")
		}, waitFor, time.Millisecond)
		f.used("/x", 2)
		f.session(other.conn.ID()).end(reasonTransportClose)
		f.used("/x", 1)
		middleware.let(errors.New("no"))
		f.gone("/x")
		slow.let(nil)
		f.idle()
	})

	// A CONNECT that waits for a slot or gets none ends its use of a child, whatever ends it.
	t.Run("no use without a task", func(t *testing.T) {
		busy := func(t *testing.T, opts Options) (f *fixture, p *peer, slow *hold) {
			opts.MaxConcurrentConnects = 1
			f, slow = start(t, opts), newHold(t)
			f.use(f.namespace("/slow"), slow.middleware)
			f.rule(DynamicNamespace{Pattern: "p", Match: under("/x"), Idle: time.Millisecond})
			p = f.dial(nil)
			f.connect(p, "/x")
			f.idle()
			return f, p, slow
		}
		removed := func(f *fixture, p *peer) {
			f.t.Helper()
			f.used("/x", 1)
			p.send("1/x,")
			f.gone("/x")
		}
		t.Run("refused", func(t *testing.T) {
			f, p, _ := busy(t, Options{HandlerQueueBytes: 50})
			other := f.dial(nil)
			other.send(`0/x,{"t":"` + strings.Repeat("x", 60) + `"}`)
			require.Equal(t, "4/x,"+refusedError, other.next())
			removed(f, p)
		})
		t.Run("overdue", func(t *testing.T) {
			// The slot is taken from the start on: the test does not depend on the time.
			f, p, slow := busy(t, Options{ConnectTimeout: 200 * time.Millisecond})
			other := f.dial(nil)
			other.send("0/slow,")
			slow.next()
			other.send("0/x,")
			for text := ""; text != "closed"; {
				text = other.next()
				require.Contains(t, []string{"4/slow," + deadlineError, "closed"}, text)
			}
			removed(f, p)
		})
		t.Run("no room for the answer", func(t *testing.T) {
			o := &observer{}
			opts := Options{ConnectTimeout: time.Hour, OutboundQueueGroups: 1}
			o.watch(&opts)
			f, p, slow := busy(t, opts)
			other := f.poller()
			require.Equal(t, http.StatusOK, other.post("40/slow,"))
			slow.next()
			require.Equal(t, http.StatusOK, other.post("40/x,"))
			f.used("/x", 2)
			slow.let(errors.New("no")) // its answer waits for a poll
			o.wait(t, "WriteBufferFull", 1)
			require.Equal(t, []string{`/x pattern="p" socket=false`}, o.infos("WriteBufferFull"))
			removed(f, p)
		})
	})

	// A CONNECT to a name that is not registered waits for its slot. The name can be registered by then.
	t.Run("registered in the queue", func(t *testing.T) {
		var asked atomic.Int32
		f := start(t, Options{MaxConcurrentConnects: 1, ConnectTimeout: time.Hour})
		slow := newHold(t)
		f.use(f.namespace("/slow"), slow.middleware)
		f.rule(DynamicNamespace{Pattern: "p", Match: func(context.Context, string, Handshake) bool { asked.Add(1); return true }})
		p, other := f.dial(nil), f.dial(nil)
		other.send("0/slow,")
		slow.next()
		other.send("0/x,")
		f.slots(f.session(other.conn.ID()), 1, 1)
		f.connect(p, "/x")
		slow.let(nil)
		ackedID(t, "0/slow,", other.next())
		ackedID(t, "0/x,", other.next())
		require.EqualValues(t, 1, asked.Load())
		f.used("/x", 2)
	})

	// The record of one that has waited too long has no credentials.
	t.Run("overdue in the queue", func(t *testing.T) {
		f := start(t, Options{MaxConcurrentConnects: 1, ConnectTimeout: 200 * time.Millisecond})
		slow := newHold(t)
		f.use(f.namespace("/slow"), slow.middleware)
		f.rule(DynamicNamespace{Pattern: "p", Match: under("/x")})
		p := f.dial(nil)
		p.send("0/slow,")
		slow.next()
		p.send(`0/x{"token":"SECRET"}`)
		for text := ""; text != "closed"; {
			text = p.next()
			require.Contains(t, []string{"4/slow," + deadlineError, "closed"}, text)
		}
		require.Eventually(t, func() bool { return len(f.log.all()) == 1 }, waitFor, time.Millisecond)
		require.Equal(t, []string{"WARN socketio: unhandled error nsp=/x{... err=" + errConnectWait.Error()}, f.log.all())
		require.Zero(t, f.counted("p"))
	})

	// The timer of a child has fired, and its goroutine comes late.
	t.Run("late timer", func(t *testing.T) {
		c := newCloses()
		f := start(t, Options{Adapter: c.factory})
		f.rule(DynamicNamespace{Pattern: "p", Match: under("/x")})
		p := f.dial(nil)
		k := f.connect(p, "/x").nsp.child
		left := func() int {
			f.used("/x", 1)
			p.send("1/x,")
			f.used("/x", 0)
			f.srv.mu.Lock()
			defer f.srv.mu.Unlock()
			return k.turn
		}
		f.idle()
		turn := left()
		f.connect(p, "/x")
		f.idle()
		f.srv.remove(k, turn)
		require.Equal(t, []string{"/x"}, f.children("p"), "it is in use")
		again := left()
		f.srv.remove(k, turn)
		require.Equal(t, []string{"/x"}, f.children("p"), "it was in use since")
		require.NoError(t, f.srv.Shutdown(bg))
		f.srv.remove(k, again)
		_, closed := c.of("/x")
		require.Equal(t, 1, closed, "the shutdown has closed the adapter")
	})

	t.Run("permanent", func(t *testing.T) {
		f := start(t, Options{})
		entered, release := make(chan struct{}), make(chan struct{})
		f.rule(DynamicNamespace{Pattern: "p", Match: under("/x"), Max: 1, Idle: time.Nanosecond, Setup: func(_ context.Context, n *Namespace) error {
			if n.Name() == "/x2" {
				close(entered)
				<-release
			}
			return nil
		}})
		p := f.dial(nil)
		s := f.connect(p, "/x1")
		require.Same(t, s.nsp, f.namespace("/x1"))
		require.Zero(t, f.counted("p"))
		p.send("1/x1,")
		f.used("/x1", 0)
		_, idle, ok := f.uses("/x1")
		require.True(t, ok)
		require.False(t, idle)
		f.srv.remove(s.nsp.child, s.nsp.child.turn) // a timer that has fired before
		require.Equal(t, []string{"/x1"}, f.children("p"))

		// One that is being created.
		p.send("0/x2,")
		receive(t, entered)
		require.Equal(t, 1, f.counted("p"))
		found := make(chan *Namespace, 1)
		go func() { n, _ := f.srv.Namespace(bg, "/x2"); found <- n }()
		require.Eventually(t, func() bool { return f.counted("p") == 0 }, waitFor, time.Millisecond)
		close(release)
		ackedID(t, "0/x2,", p.next())
		n := receive(t, found)
		require.Equal(t, "p", n.Pattern())
		p.send("1/x2,")
		f.used("/x2", 0)
		_, idle, _ = f.uses("/x2")
		require.False(t, idle)
		require.Equal(t, []string{"/x1", "/x2"}, f.children("p"))
		require.Empty(t, f.namespace("/x3").Pattern(), "the application creates an ordinary one")
		f.connect(p, "/x3")
	})

	// A call that does not wait for the creation does not make its namespace permanent.
	t.Run("ended ctx", func(t *testing.T) {
		ended, cancel := context.WithCancel(bg)
		cancel()
		f := start(t, Options{})
		entered, release := make(chan struct{}), make(chan struct{})
		goOn := sync.OnceFunc(func() { close(release) })
		defer goOn()
		f.rule(DynamicNamespace{Pattern: "p", Match: under("/x"), Idle: time.Hour, Setup: func(context.Context, *Namespace) error {
			close(entered)
			<-release
			return nil
		}})
		p := f.dial(nil)
		p.send("0/x,")
		receive(t, entered)
		_, err := f.srv.Namespace(ended, "/x")
		require.ErrorIs(t, err, context.Canceled)
		require.Equal(t, 1, f.counted("p"))
		goOn()
		ackedID(t, "0/x,", p.next())
		n, err := f.srv.Namespace(ended, "/x")
		require.NoError(t, err)
		require.Equal(t, "/x", n.Name())
		require.Zero(t, f.counted("p"), "the call has returned it")
	})

	// A rule matches while the application creates the namespace: the CONNECT waits for that one.
	t.Run("joins the application", func(t *testing.T) {
		entered, release := make(chan struct{}), make(chan struct{})
		f := start(t, Options{Adapter: func(ctx context.Context, n *Namespace) (Adapter, error) {
			if n.Name() == "/x1" {
				close(entered)
				<-release
			}
			return MemoryAdapter(ctx, n)
		}})
		matched := make(chan struct{}, 2)
		f.rule(DynamicNamespace{Pattern: "p", Max: 1, Idle: -1, Match: func(context.Context, string, Handshake) bool { matched <- struct{}{}; return true }})
		p := f.dial(nil)
		f.connect(p, "/x0") // has the only place
		receive(t, matched)
		created := make(chan *Namespace, 1)
		go func() { n, _ := f.srv.Namespace(bg, "/x1"); created <- n }()
		receive(t, entered)
		p.send("0/x1,")
		receive(t, matched)
		close(release)
		ackedID(t, "0/x1,", p.next())
		require.Empty(t, receive(t, created).Pattern())
		require.Equal(t, []string{"/x0"}, f.children("p"))
		p.send("1/x0,")
		f.used("/x0", 0)
		_, idle, ok := f.uses("/x0")
		require.True(t, ok && !idle, "a negative Idle removes nothing")
	})

	// While the namespace is not known, the CONNECT is pending as any other.
	t.Run("pending", func(t *testing.T) {
		o := &observer{}
		opts := Options{MaxConcurrentConnects: 1, ConnectTimeout: time.Hour}
		o.watch(&opts)
		f := start(t, opts)
		entered, pass := make(chan string, 8), make(chan bool)
		f.rule(DynamicNamespace{Pattern: "p", Match: func(ctx context.Context, _ string, h Handshake) bool {
			entered <- string(h.Auth)
			matches := <-pass
			if ctx.Err() == nil && string(h.Auth) != "{}" {
				t.Error("the context goes on after the end of the CONNECT")
			}
			return matches
		}})
		p := f.dial(nil)
		p.send(`0/x,{"n":1}`)
		require.Equal(t, `{"n":1}`, receive(t, entered))
		p.send(`2/x,["early"]`)
		p.send(`0/x,{"n":2}`) // ends the first, and waits for its Match
		p.send(`0/x,{}`)      // takes the place of the second
		ses := f.session(p.conn.ID())
		f.slots(ses, 1, 1)
		require.Eventually(t, func() bool { // the server has handled the last
			ses.mu.Lock()
			defer ses.mu.Unlock()
			return len(ses.waiting) == 1 && string(ses.waiting[0].auth) == "{}"
		}, waitFor, time.Millisecond)
		pass <- true
		require.Equal(t, `{}`, receive(t, entered))
		require.Empty(t, f.srv.Namespaces(), "the match of a CONNECT that has ended creates nothing")
		pass <- true
		ackedID(t, "0/x,", p.next())
		f.settled(ses)

		p.send(`0/y,{"n":3}`)
		receive(t, entered)
		p.send("1/y,")
		require.Eventually(t, func() bool { ses.mu.Lock(); defer ses.mu.Unlock(); return len(ses.searches) == 0 }, waitFor, time.Millisecond)
		pass <- true
		f.settled(ses)
		require.Equal(t, []string{"DEBUG socketio: packet dropped nsp=/x type=EVENT"}, f.log.all())
		require.Equal(t, []string{
			`/x pattern="" socket=false Invalid namespace: socketio: socket closed: client namespace disconnect`,
			`/x pattern="p" socket=true`,
			`/y pattern="" socket=false Invalid namespace: socketio: socket closed: client namespace disconnect`,
		}, o.infos("ConnectEnd"))

		p.send(`0/z,{"n":4}`)
		receive(t, entered)
		p.send(`0/z2,{"n":5}`)
		f.slots(ses, 1, 1)
		p.send("1/free,") // a violation ends the session, and with it both
		require.Equal(t, "closed", p.next())
		pass <- true
		f.settled(ses)
		require.Equal(t, []NamespaceInfo{{Name: "/x"}}, f.srv.Namespaces())
	})

	// The names count as the credentials do, and the hooks and metrics do not get them.
	t.Run("budget", func(t *testing.T) {
		o := &observer{}
		opts := Options{MaxConcurrentConnects: 1, ConnectTimeout: time.Hour, HandlerQueueBytes: 100}
		o.watch(&opts)
		f := start(t, opts)
		h := newHold(t)
		f.rule(DynamicNamespace{Pattern: "p", Match: func(context.Context, string, Handshake) bool { return h.run(bg, nil) == nil }})
		p := f.dial(nil)
		first, second := "/"+strings.Repeat("a", 59), "/"+strings.Repeat("b", 59)
		p.send("0" + first + ",")
		h.next()
		p.send("0" + second + ",")
		require.Equal(t, "4"+second+","+refusedError, p.next())
		require.ErrorIs(t, of[error](o.wait(t, "ConnectEnd", 1)[0]), ErrUnknownNamespace)
		h.let(nil)
		ackedID(t, "0"+first+",", p.next())
		f.settled(f.session(p.conn.ID()))

		opts = Options{OutboundQueueBytes: controlBytes}
		o = &observer{}
		o.watch(&opts)
		f = start(t, opts)
		f.rule(DynamicNamespace{Pattern: "p", Match: under("/")})
		p = f.dial(nil)
		p.send("0/x,")
		require.Equal(t, "closed", p.next())
		o.wait(t, "WriteBufferFull", 1) // the hook follows the end of the session
		require.Equal(t, []string{` pattern="" socket=false`}, o.infos("WriteBufferFull"))
	})

	// The answer to a CONNECT for a child that exists does not fit beside the one of another CONNECT. The
	// hook has the Pattern, which the metric takes in place of the name that the client chose.
	t.Run("overflow of a child", func(t *testing.T) {
		o := &observer{}
		opts := Options{OutboundQueueBytes: controlBytes + len("/x1")}
		o.watch(&opts)
		f := start(t, opts)
		h := newHold(t)
		f.rule(DynamicNamespace{Pattern: "p", Match: under("/x"), Setup: func(_ context.Context, n *Namespace) error {
			if n.Name() == "/x1" {
				return n.Use(h.middleware)
			}
			return nil
		}})
		f.connect(f.dial(nil), "/x2")
		p := f.dial(nil)
		p.send("0/x1,")
		h.next()
		p.send("0/x2,")
		require.Equal(t, "closed", p.next())
		o.wait(t, "WriteBufferFull", 1)
		require.Equal(t, []string{`/x2 pattern="p" socket=false`}, o.infos("WriteBufferFull"))
		h.open()
		f.idle()
	})

	// ConnectTimeout goes on when the CONNECT has created its namespace.
	for _, blocks := range []string{"middleware", "OnConnect"} {
		t.Run("blocked "+blocks+" of a new child", func(t *testing.T) {
			atDeadline(t, 50*time.Millisecond, func(t *testing.T, timeout time.Duration) bool {
				o := &observer{}
				opts := Options{ConnectTimeout: timeout}
				o.watch(&opts)
				f := start(t, opts)
				h := newHold(t)
				f.rule(DynamicNamespace{Pattern: "p", Match: under("/x"), Setup: func(_ context.Context, n *Namespace) error {
					if blocks == "middleware" {
						return n.Use(h.middleware)
					}
					return n.OnConnect(h.run)
				}})
				p := f.dial(nil)
				p.send("0/x,")
				s, answer := h.nextOr(p)
				if s == nil {
					require.Equal(t, "4/x,"+deadlineError, answer)
					return false // the deadline came before the callback
				}
				require.Equal(t, "4/x,"+deadlineError, p.next(), "the callback has not returned")
				h.open()
				err := of[error](o.wait(t, "ConnectEnd", 1)[0])
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.NotErrorIs(t, err, ErrUnknownNamespace)
				require.Equal(t, []string{`/x pattern="p" socket=true context deadline exceeded`}, o.infos("ConnectEnd"))
				f.settled(f.session(p.conn.ID()))
				return true
			})
		})
	}

	ending := func(t *testing.T, f *fixture) {
		t.Helper()
		ctx, cancel := context.WithTimeout(bg, 20*time.Millisecond)
		defer cancel()
		require.ErrorIs(t, f.srv.Shutdown(ctx), context.DeadlineExceeded)
	}

	t.Run("Shutdown during Setup", func(t *testing.T) {
		c := newCloses()
		f := start(t, Options{Adapter: c.factory, ConnectTimeout: time.Hour})
		entered, release := make(chan context.Context, 1), make(chan struct{})
		f.rule(DynamicNamespace{Pattern: "p", Match: under("/x"), Setup: func(ctx context.Context, _ *Namespace) error {
			entered <- ctx
			<-release
			return nil
		}})
		p := f.dial(nil)
		p.send("0/x,")
		ctx := receive(t, entered)
		ending(t, f)
		require.Error(t, ctx.Err())
		require.Equal(t, "closed", p.next(), "no answer: the client connects again")
		require.NoError(t, f.srv.Close(), "it waits for no Setup")
		close(release)
		require.NoError(t, f.srv.Shutdown(bg))
		built, _ := c.of("/x")
		require.Zero(t, built)
		require.Empty(t, f.log.all())
	})

	// Shutdown has begun during Setup and has not reached the session. A CONNECT_ERROR would keep the
	// client from connecting again, and the failure is that of the shutdown.
	t.Run("Shutdown before the drain of the session", func(t *testing.T) {
		for name, result := range map[string]error{"Setup returns": nil, "Setup fails": errors.New("canceled")} {
			t.Run(name, func(t *testing.T) {
				f := start(t, Options{ConnectTimeout: time.Hour})
				entered, release := make(chan struct{}), make(chan struct{})
				f.rule(DynamicNamespace{Pattern: "p", Match: under("/x"), Setup: func(context.Context, *Namespace) error {
					close(entered)
					<-release
					return result
				}})
				p := f.dial(nil)
				p.send("0/x,")
				receive(t, entered)
				f.srv.mu.Lock()
				f.srv.closing = true
				f.srv.mu.Unlock()
				close(release)
				require.Equal(t, "closed", p.next(), "the client got an answer")
				f.idle()
				require.Empty(t, f.log.all())
			})
		}
	})

	t.Run("Shutdown during Match", func(t *testing.T) {
		f := start(t, Options{ConnectTimeout: time.Hour})
		h := newHold(t)
		f.rule(DynamicNamespace{Pattern: "p", Match: func(context.Context, string, Handshake) bool { return h.run(bg, nil) == nil }})
		p := f.dial(nil)
		p.send("0/x,")
		h.next()
		ending(t, f)
		require.Equal(t, "closed", p.next())
		require.NoError(t, f.srv.Close(), "it waits for no Match")
		h.let(nil)
		require.NoError(t, f.srv.Shutdown(bg))
		require.Empty(t, f.srv.Namespaces())
	})

	// The adapter of a removal is closed once, both ends of the server wait for that, and its error
	// goes to the log, whose handler can end the server.
	t.Run("Shutdown during a removal", func(t *testing.T) {
		c := newCloses()
		entered, release := make(chan struct{}), make(chan struct{})
		c.close = func(string) error { close(entered); <-release; return errors.New("late") }
		f := start(t, Options{Adapter: c.factory})
		f.rule(DynamicNamespace{Pattern: "p", Match: under("/x"), Idle: time.Nanosecond})
		p := f.dial(nil)
		f.connect(p, "/x")
		p.send("1/x,")
		receive(t, entered)
		ending(t, f)
		closed := make(chan error, 1)
		go func() { closed <- f.srv.Close() }()
		select {
		case err := <-closed:
			t.Fatalf("Close returned %v before the adapter was closed", err)
		case <-time.After(10 * time.Millisecond): // can only miss a fault
		}
		called := make(chan error, 1)
		f.log.watch("socketio: unhandled error", func() { called <- f.srv.Close() })
		close(release)
		require.NoError(t, receive(t, closed))
		require.NoError(t, receive(t, called))
		require.NoError(t, f.srv.Shutdown(bg))
		require.Equal(t, []string{`WARN socketio: unhandled error nsp=/x err=socketio: namespace "/x": close adapter: late`}, f.log.all())
		_, n := c.of("/x")
		require.Equal(t, 1, n)
	})

	// Shutdown waits for the record of a removal too.
	t.Run("Shutdown during the record of a removal", func(t *testing.T) {
		c := newCloses()
		entered, release := make(chan struct{}), make(chan struct{})
		c.close = func(string) error { close(entered); <-release; return errors.New("late") }
		f := start(t, Options{Adapter: c.factory})
		f.rule(DynamicNamespace{Pattern: "p", Match: under("/x"), Idle: time.Nanosecond})
		p := f.dial(nil)
		f.connect(p, "/x")
		p.send("1/x,")
		receive(t, entered)
		done := make(chan error, 1)
		go func() { done <- f.srv.Shutdown(bg) }()
		f.waitStack("(*Server).finish.")
		f.log.watch("socketio: unhandled error", func() { time.Sleep(10 * time.Millisecond) }) // can only miss a fault
		close(release)
		require.NoError(t, receive(t, done))
		require.Len(t, f.log.all(), 1)
	})

	// A removal is in progress until it was reported and its adapter closed, also when there is nothing
	// to close.
	t.Run("an ended ctx during a removal", func(t *testing.T) {
		f := start(t, Options{})
		f.rule(DynamicNamespace{Pattern: "p", Match: under("/x"), Idle: time.Nanosecond})
		entered, release := make(chan struct{}), make(chan struct{})
		goOn := sync.OnceFunc(func() { close(release) })
		defer goOn()
		_, err := f.srv.Observe(Observer{Notify: func(o Observation) {
			if o.Kind == ObserveNamespaceRemoved {
				close(entered)
				<-release
			}
		}})
		require.NoError(t, err)
		p := f.dial(nil)
		f.connect(p, "/x")
		p.send("1/x,")
		receive(t, entered)
		f.idle()
		ctx, cancel := context.WithCancel(bg)
		cancel()
		require.ErrorIs(t, f.srv.Shutdown(ctx), context.Canceled)
		goOn()
		receive(t, f.srv.removals.returned())
		require.NoError(t, f.srv.Shutdown(bg))
		require.NoError(t, f.srv.Shutdown(ctx))
	})

	// The next namespace of a name is reported behind the removal of the last one, however the observer
	// is scheduled.
	t.Run("removal is reported first", func(t *testing.T) {
		f := start(t, Options{})
		f.rule(DynamicNamespace{Pattern: "p", Match: under("/x"), Idle: time.Nanosecond})
		entered, release := make(chan struct{}), make(chan struct{})
		goOn := sync.OnceFunc(func() { close(release) })
		defer goOn()
		var once sync.Once
		_, err := f.srv.Observe(Observer{Notify: func(o Observation) {
			if o.Kind == ObserveNamespaceRemoved {
				once.Do(func() { close(entered); <-release })
			}
		}})
		require.NoError(t, err)
		seen := watchServer(t, f.srv, false)
		p := f.dial(nil)
		f.connect(p, "/x")
		p.send("1/x,")
		receive(t, entered)
		p.send("0/x,")
		f.waitStack("(*Server).create(")
		goOn()
		again := ackedID(t, "0/x,", p.next())
		f.idle() // an observer learns of the socket behind the ack
		var kinds []string
		for _, line := range seen.take(map[SocketID]string{again: "again"}) {
			kinds = append(kinds, strings.Fields(line)[0])
		}
		require.Equal(t, []string{"namespace", "connected", "disconnected", "removed", "namespace", "connected"}, kinds)
	})

	t.Run("churn", func(t *testing.T) {
		c := newCloses()
		srv, _ := quietServer(t, Options{Adapter: c.factory})
		f := &fixture{t: t, srv: srv}
		var broadcasts atomic.Int32
		require.NoError(t, srv.NamespaceFunc(DynamicNamespace{
			Pattern: "p", Match: under("/x"), Idle: time.Millisecond,
			Setup: func(_ context.Context, n *Namespace) error {
				return n.OnDisconnect(func(context.Context, *Socket, string) {
					// A recipient can leave during the broadcast; the namespace cannot.
					if _, err := news.EmitTo(bg, n.To(), "left"); errors.Is(err, ErrNamespaceClosed) {
						t.Error(err)
					}
					broadcasts.Add(1)
				})
			},
		}))
		first := srv.Snapshot(everything)
		seen := watchServer(t, srv, false)
		var clients sync.WaitGroup
		var stopped atomic.Bool
		defer clients.Wait()
		defer stopped.Store(true)
		for i := range 4 {
			clients.Go(func() {
				rnd := rand.New(rand.NewPCG(uint64(i), 7))
				for round := 0; !stopped.Load(); round++ {
					ses := newSession(srv, quietConn{id: fmt.Sprint(i, "/", round)})
					if !srv.track(ses) {
						t.Error("the server is closed")
						return
					}
					_ = ses.handle(parser.Packet{Type: parser.Connect, Namespace: fmt.Sprintf("/x%d", rnd.IntN(3))})
					for connects := rnd.IntN(4) > 0; connects; runtime.Gosched() { // else it leaves at once
						ses.mu.Lock()
						connects = len(ses.tasks) > 0
						ses.mu.Unlock()
					}
					ses.end(reasonTransportClose)
					time.Sleep(time.Duration(rnd.IntN(4)) * time.Millisecond) // gives the timers a chance
				}
			})
		}
		var snaps []Snapshot
		removed := func() (n int) {
			for _, o := range seen.list() {
				if o.Kind == ObserveNamespaceRemoved {
					n++
				}
			}
			return n
		}
		for limit := time.Now().Add(4 * waitFor); removed() < 30 || broadcasts.Load() < 30; {
			require.True(t, time.Now().Before(limit), "%d removals, %d ends", removed(), broadcasts.Load())
			changedBy(t, srv, 10)
			srv.mu.Lock()
			for name, creation := range srv.namespaces {
				if k := creation.child; k != nil && k.users < 0 {
					t.Errorf("%s has %d uses", name, k.users)
				}
			}
			srv.mu.Unlock()
			if len(snaps) < 25 {
				snaps = append(snaps, srv.Snapshot(everything))
			}
		}
		stopped.Store(true)
		clients.Wait()
		for _, name := range []string{"/x0", "/x1", "/x2"} {
			f.gone(name)
			built, closed := c.of(name)
			require.Equal(t, built, closed, name)
		}
		last := srv.Snapshot(everything)
		require.Equal(t, []NamespaceInfo{{Name: "/"}}, last.Namespaces)
		for _, snap := range append(snaps, last) {
			before := modelOf(first)
			before.replay(t, seen.list(), first.Watermark, snap.Watermark)
			before.equals(t, modelOf(snap))
			after := modelOf(snap)
			after.replay(t, seen.list(), snap.Watermark, last.Watermark)
			after.equals(t, modelOf(last))
		}
		require.Zero(t, f.counted("p"))
	})
}
