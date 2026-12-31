package socketio

import (
	"context"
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

	"github.com/stretchr/testify/require"
)

// dynamicFailures is the part of TestDynamicNamespaces on creations that fail: who gets the error, and
// what it says.
func dynamicFailures(t *testing.T) {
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

	// Two CONNECTs wait when Setup fails, and the last one to go on has ended for another reason. There is
	// one record, that of the CONNECT which is refused for the failure, or else that of the last one.
	for name, refused := range map[string]bool{"one refused, one ended": true, "both ended": false} {
		t.Run(name, func(t *testing.T) {
			f, entered, fail := failing(t, Options{ConnectTimeout: time.Hour})
			p, other := f.dial(nil), f.dial(nil)
			p.send("0/x,")
			receive(t, entered)
			other.send("0/x,")
			f.used("/x", 2)
			// end ends the CONNECT of a client. Its task goes on behind goOn.
			end := func(p *peer) (goOn func()) {
				ses := f.session(p.conn.ID())
				goOn = f.lock(&ses.mu)
				ses.endSearch(ses.searches["/x"], reasonClientDisconnect, nil)
				return goOn
			}
			last := end(other)
			if refused {
				fail()
				require.Equal(t, "4/x,"+internalError, p.next())
				f.settled(f.session(p.conn.ID()))
			} else {
				first := end(p)
				fail()
				first()
				f.settled(f.session(p.conn.ID()))
			}
			last()
			f.idle()
			require.Equal(t, record, f.log.all())
		})
	}

	// The name in an error is that of the records: cut while the namespace does not exist, and whole when a
	// rule has created it.
	t.Run("name in the error", func(t *testing.T) {
		o := &observer{}
		opts := Options{}
		o.watch(&opts)
		f := start(t, opts)
		f.rule(DynamicNamespace{Pattern: "p", Match: under("/"), Setup: func(context.Context, *Namespace) error { return errors.New("down") }})
		p := f.dial(nil)
		long := "/" + strings.Repeat("a", 2*loggedName)
		p.send("0" + long + ",")
		require.Equal(t, "4"+long+","+internalError, p.next())
		f.idle()
		failure := `socketio: namespace "` + long[:loggedName] + `": down`
		require.EqualError(t, of[error](o.wait(t, "ConnectEnd", 1)[0]), failure)
		require.Equal(t, []string{"WARN socketio: unhandled error nsp=" + long[:loggedName] + " err=" + failure}, f.log.all())

		c := newCloses()
		c.close = func(string) error { return errors.New("down") }
		f = start(t, Options{Adapter: c.factory})
		f.rule(DynamicNamespace{Pattern: "p", Match: under("/x"), Idle: time.Nanosecond})
		p = f.dial(nil)
		f.connect(p, "/x{1}")
		p.send("1/x{1},")
		f.gone("/x{1}")
		receive(t, f.srv.logging.returned())
		failure = `socketio: namespace "/x{1}": close adapter: down`
		require.Equal(t, []string{"WARN socketio: unhandled error nsp=/x{1} err=" + failure}, f.log.all(), "of a removal")
		f.connect(p, "/x{1}")
		require.EqualError(t, f.srv.Shutdown(bg), failure)
		f.srv.closeErrs = nil // for the cleanup
	})

	// Match returns true when the deadline has passed and its timer has not run: the task has no limit step,
	// which starts the timer. The CONNECT has not found a rule.
	t.Run("match after the deadline", func(t *testing.T) {
		o := &observer{}
		opts := Options{}
		o.watch(&opts)
		f := start(t, opts)
		f.rule(DynamicNamespace{Pattern: "p", Match: under("/x")})
		p := f.dial(nil)
		ses := f.opened(p)
		ses.mu.Lock()
		s, err := ses.begin(&waitingConnect{name: "/x"})
		ses.mu.Unlock()
		require.NoError(t, err)
		ctx, cancel := context.WithDeadline(s.ctx, time.Unix(0, 0))
		defer cancel()
		task := &connectTask{s: s, q: s.search, hook: s.ctx, ctx: ctx}
		task.steps = []func(){task.seek, task.refuse, task.end, task.logRefused, task.free}
		task.run()
		require.Equal(t, "4/x,"+deadlineError, p.next())
		require.Equal(t, []string{`/x pattern="" socket=false Invalid namespace: context deadline exceeded`}, o.infos("ConnectEnd"))
		require.Empty(t, f.srv.Namespaces())
		require.Zero(t, f.counted("p"))
		f.settled(ses)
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
}

// creationPanicCase selects what the process that TestCreationPanic starts does.
const creationPanicCase = "SOCKETIO_TEST_CREATION_PANIC"

// TestCreationPanic: a panic of Setup or of the adapter factory ends the process with that panic and
// calls no other code of the application, whoever waits for the namespace. Each case runs in a process
// of its own.
func TestCreationPanic(t *testing.T) {
	if name := os.Getenv(creationPanicCase); name != "" {
		panicInCreation(t, name)
	}
	for _, code := range []string{"Setup", "factory", "error of the factory"} {
		for _, waits := range []string{"nobody", "CONNECT", "Server.Namespace"} {
			name := code + "/" + waits
			t.Run(name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(bg, time.Minute) // only a hang reaches it
				defer cancel()
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCreationPanic$")
				cmd.Env = append(os.Environ(), creationPanicCase+"="+name)
				out, err := cmd.CombinedOutput()
				require.NoError(t, ctx.Err(), "the process went on: %s", out)
				var exit *exec.ExitError
				require.ErrorAs(t, err, &exit)
				require.Equal(t, 2, exit.ExitCode(), "%s", out)
				require.Contains(t, string(out), "panic: "+name)
				require.NotContains(t, string(out), applicationCalled)
			})
		}
	}
}

// applicationCalled is printed for a call of the application behind the panic.
const applicationCalled = "the application was called: "

// panicInCreation creates a namespace whose Setup or factory panics when only the one that the case names
// waits for it, and does not return. A call of the application behind the panic is printed and blocks.
func panicInCreation(t *testing.T, name string) {
	code, waits, _ := strings.Cut(name, "/")
	called := func(what string) {
		fmt.Fprintln(os.Stderr, applicationCalled+what)
		select {}
	}
	entered, release := make(chan struct{}), make(chan struct{})
	fail := func(n *Namespace) {
		close(entered)
		<-release
		if waits != "nobody" {
			// A creation that is settled behind the panic needs this lock to wake the one that waits.
			// It hangs then, in place of a race between what that one calls and the end of the process.
			n.srv.mu.Lock()
		}
		panic(name)
	}
	var panics atomic.Bool
	f := start(t, Options{
		ConnectTimeout: time.Hour,
		Hooks: &Hooks{ConnectEnd: func(context.Context, SocketInfo, error, time.Duration) {
			if panics.Load() {
				called("ConnectEnd")
			}
		}},
		Adapter: func(_ context.Context, n *Namespace) (Adapter, error) {
			if code == "factory" {
				fail(n)
			}
			return nil, textError(func() string { fail(n); return "" })
		},
	})
	f.rule(DynamicNamespace{Pattern: "p", Match: under("/x"), Setup: func(_ context.Context, n *Namespace) error {
		if code == "Setup" {
			fail(n)
		}
		return nil
	}})
	p := f.dial(nil)
	p.send("0/x,")
	receive(t, entered)
	if waits == "Server.Namespace" {
		go func() { _, _ = f.srv.Namespace(bg, "/x"); called("the caller of Namespace") }()
		require.Eventually(t, func() bool { return f.counted("p") == 0 }, waitFor, time.Millisecond)
	}
	if waits != "CONNECT" {
		p.send("1/x,")
		f.used("/x", 0)
		f.idle()
	}
	f.log.watch("socketio: unhandled error", func() { called("the log handler") })
	panics.Store(true)
	close(release)
	select {} // the parent stops a process that does not end
}

// TestCreationExit: a Setup or a factory that ends its goroutine has failed, and the process goes on. When
// nobody waits, the server logs it.
func TestCreationExit(t *testing.T) {
	for code, text := range map[string]string{
		"Setup":                errSetupExited.Error(),
		"factory":              "the adapter factory ended its goroutine",
		"error of the factory": "the Error method of the error of the adapter factory ended its goroutine",
	} {
		t.Run(code, func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			goOn := sync.OnceFunc(func() { close(release) })
			exit := func() string { close(entered); <-release; runtime.Goexit(); return "" }
			f := start(t, Options{ConnectTimeout: time.Hour, Adapter: func(context.Context, *Namespace) (Adapter, error) {
				if code == "factory" {
					exit()
				}
				return nil, textError(exit)
			}})
			t.Cleanup(goOn)
			f.rule(DynamicNamespace{Pattern: "p", Match: under("/x"), Setup: func(context.Context, *Namespace) error {
				if code == "Setup" {
					exit()
				}
				return nil
			}})
			p := f.dial(nil)
			p.send("0/x,")
			receive(t, entered)
			p.send("1/x,")
			f.used("/x", 0)
			goOn()
			require.Eventually(t, func() bool { return len(f.log.all()) > 0 }, waitFor, time.Millisecond)
			f.idle()
			require.Equal(t, []string{`WARN socketio: unhandled error nsp=/x err=socketio: namespace "/x": ` + text}, f.log.all())
			require.Zero(t, f.counted("p"))
			require.NoError(t, f.shutdown())
		})
	}
}

// dynamicQueue is the part of TestDynamicNamespaces on CONNECTs that wait for a slot, and on a removal
// that comes late.
func dynamicQueue(t *testing.T) {
	// A CONNECT that waits for a slot or gets none ends its use of a child, whatever ends it.
	t.Run("no use without a task", func(t *testing.T) {
		busy := func(t *testing.T, opts Options) (f *fixture, p *peer, slow *hold) {
			opts.MaxConcurrentConnects = 1
			f, slow = start(t, opts), newHold(t)
			f.use(f.namespace("/slow"), slow.middleware)
			f.rule(DynamicNamespace{Pattern: "p", Match: under("/x"), Idle: time.Millisecond})
			p = f.dial(nil)
			p.send("0/x,")
			answer := p.next()
			if answer == "4/x,"+deadlineError {
				return f, nil, slow // only the case with a short ConnectTimeout expects it
			}
			ackedID(t, "0/x,", answer)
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
			atDeadline(t, 200*time.Millisecond, func(t *testing.T, timeout time.Duration) bool {
				f, p, slow := busy(t, Options{ConnectTimeout: timeout})
				if p == nil {
					return false // the deadline came before the child
				}
				// The slot is taken from here on, however long the next steps take.
				other := f.dial(nil)
				other.send("0/slow,")
				slow.next()
				other.send("0/x,")
				for text := ""; text != "closed"; {
					text = other.next()
					require.Contains(t, []string{"4/slow," + deadlineError, "closed"}, text)
				}
				removed(f, p)
				return true
			})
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

			// The hook does not get a name that is not registered: a metric would have it.
			other = f.poller()
			require.Equal(t, http.StatusOK, other.post("40/slow,"))
			slow.next()
			require.Equal(t, http.StatusOK, other.post(`40/y{"token":"SECRET"}`))
			f.slots(f.session(other.sid), 1, 1)
			slow.let(errors.New("no"))
			o.wait(t, "WriteBufferFull", 2)
			require.Equal(t, ` pattern="" socket=false`, o.infos("WriteBufferFull")[1])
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
}
