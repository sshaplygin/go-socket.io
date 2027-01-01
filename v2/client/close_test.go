package client

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

func TestClientClose(t *testing.T) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		f := start(t, tr, engineio.Options{})
		require.NoError(t, f.cl.Close(), "a new client")
		calls := f.watch()
		p := f.connect("a")
		calls.expect(t, "connect")
		ctx := f.ctx()
		request := make(chan error, 1)
		go func() {
			_, err := f.cl.RequestAck(bg, event(`["wait"]`))
			request <- err
		}()
		require.Equal(t, `20["wait"]`, p.next())
		const n = 100
		for i := range n {
			require.NoError(t, f.cl.SendPacket(bg, event(fmt.Sprintf(`["n",%d]`, i))))
		}
		require.NoError(t, f.cl.Close())
		require.Error(t, ctx.Err())
		f.ended()
		require.ErrorIs(t, receive(t, request), socketio.ErrSocketClosed)
		require.NoError(t, f.cl.Close(), "a second call")
		for i := range n {
			require.Equal(t, fmt.Sprintf(`2["n",%d]`, i), p.next())
		}
		require.Equal(t, "1", p.next())
		require.Equal(t, "closed", p.next())
		calls.expect(t, "disconnect: "+clientDisconnect)
		f.rested(calls)
		require.Empty(t, f.log.all())
	})

	// The writer is held, so the queue of the closed connection does not end by itself.
	stalled := func(t *testing.T, engine engineio.Options, opts ...Option) (*fixture, *peer) {
		g := &gated{Transport: websocket.Default}
		g.shut()()
		f := start(t, g, engine, opts...)
		p := f.connect("a")
		f.queued(0)
		t.Cleanup(g.shut())
		require.NoError(t, f.cl.SendPacket(bg, event(`["last"]`)))
		require.NoError(t, f.cl.Close())
		return f, p
	}

	// The server has disconnected the namespaces of the client, whose handlers hold up the events of
	// before: Close discards those of each namespace, and OnDisconnect still runs.
	t.Run("ended client", func(t *testing.T) {
		f := start(t, nil, engineio.Options{})
		calls := f.watch()
		leave := f.blocks("block")
		other, others := f.cl.Socket("/b"), make(chan string, 8)
		other.OnDisconnect(func(_ context.Context, _ *Socket, reason string) { others <- "disconnect: " + reason })
		for _, name := range []string{"block", "e"} {
			require.NoError(t, other.RegisterEvent(name, func(context.Context, socketio.Endpoint, socketio.RawEvent) error {
				others <- name
				<-leave
				return nil
			}))
		}
		p := f.connect("a")
		calls.expect(t, "connect")
		p.open(other, "b")
		p.send(`2/b,["block"]`)
		require.Equal(t, "block", receive(t, others))
		p.send(`2/b,["e"]`)
		p.send("1/b,")
		p.send(`2["block"]`)
		p.send(`2["e",1]`)
		p.send(`2["e",2]`)
		p.ends("1")
		require.Eventually(t, func() bool { return !f.cl.Connected() && !other.Connected() }, waitFor, time.Millisecond)
		require.NoError(t, f.cl.Close())
		close(leave)
		calls.expect(t, "disconnect: "+serverDisconnect)
		require.Equal(t, "disconnect: "+serverDisconnect, receive(t, others))
		f.rested(calls)
		f.ended()
		require.Empty(t, others)
	})

	// The Close of a connection waits for the network, and no method of the client waits for it.
	t.Run("connection whose Close blocks", func(t *testing.T) {
		stuck := &stuckClose{Transport: websocket.Default, entered: make(chan struct{}, 8), leave: make(chan struct{})}
		f := start(t, stuck, engineio.Options{})
		f.connect("a")
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = f.cl.Close()
			<-stuck.entered
			f.cl.Connected()
		}()
		select {
		case <-done:
		case <-time.After(waitFor):
			t.Error("the client waits for the connection")
		}
		close(stuck.leave)
	})

	// A dial can bring its connection after the client has left it. It is closed like any other.
	t.Run("connection that comes late", func(t *testing.T) {
		f := start(t, nil, engineio.Options{})
		late := &lateConn{entered: make(chan struct{}), leave: make(chan struct{})}
		done := make(chan struct{})
		go func() {
			defer close(done)
			f.cl.dialed(&link{cancel: func() {}}, late, nil)
			<-late.entered
			f.cl.Connected()
		}()
		select {
		case <-done:
		case <-time.After(waitFor):
			t.Error("the client waits for the connection")
		}
		close(late.leave)
	})

	t.Run("Connect while it drains", func(t *testing.T) {
		g := &gated{Transport: websocket.Default}
		g.shut()()
		f := start(t, g, engineio.Options{})
		calls := f.watch()
		old := f.connect("a")
		calls.expect(t, "connect")
		f.queued(0)
		reopen := g.shut()
		require.NoError(t, f.cl.SendPacket(bg, event(`["last"]`)))
		require.NoError(t, f.cl.Close())
		result := make(chan error, 1)
		go func() { result <- f.cl.Connect(bg) }()
		p := receive(t, f.peers) // the drain holds up nothing
		require.NoError(t, f.cl.SendPacket(bg, event(`["next"]`)))
		reopen()
		require.Equal(t, "0", p.next())
		p.send(`0{"sid":"b"}`)
		require.NoError(t, receive(t, result))
		require.Equal(t, `2["next"]`, p.next())
		require.Equal(t, `2["last"]`, old.next())
		require.Equal(t, "1", old.next())
		require.Equal(t, "closed", old.next())
		calls.expect(t, "disconnect: "+clientDisconnect, "connect")
		require.Equal(t, socketio.SocketID("b"), f.cl.ID())
		f.synced(p)
	})

	for name, tc := range map[string]struct {
		pingTimeout time.Duration
		opts        []Option
	}{
		"WithCloseTimeout":       {time.Minute, []Option{WithCloseTimeout(10 * time.Millisecond)}},
		"a shorter ping timeout": {10 * time.Millisecond, []Option{WithCloseTimeout(time.Hour)}},
		"no WithCloseTimeout":    {10 * time.Millisecond, nil},
	} {
		t.Run("bound, "+name, func(t *testing.T) {
			_, p := stalled(t, engineio.Options{PingTimeout: tc.pingTimeout}, tc.opts...)
			require.Equal(t, "closed", p.next())
		})
	}

	t.Run("lost while it drains", func(t *testing.T) {
		f, p := stalled(t, engineio.Options{})
		require.NoError(t, p.conn.Close())
		f.ended()
	})
}

// TestClientExit: Close and runtime.Goexit in every callback, handler and log handler. The client
// goes on as its contract says, and nothing is left behind.
func TestClientExit(t *testing.T) {
	// interfere returns the callbacks of a client that call act once in the one called where. The
	// other calls are reported.
	interfere := func(f *fixture, where string, act func()) calls {
		calls := make(calls, 64)
		did := false
		at := func(name string) {
			calls <- name
			if name == where && !did { // the callbacks run one at a time
				did = true
				act()
			}
		}
		f.cl.OnConnect(func(context.Context, *Client) error { at("connect"); return nil })
		f.cl.OnDisconnect(func(_ context.Context, _ *Client, reason string) { at("disconnect") })
		f.cl.OnError(func(_ context.Context, _ *Client, err error) { at("error") })
		f.handle("fail", func(context.Context, socketio.Endpoint, socketio.RawEvent) error { at("handler"); return errPrivate })
		f.handle("e", func(context.Context, socketio.Endpoint, socketio.RawEvent) error { at("event"); return nil })
		return calls
	}
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		for _, tc := range []struct {
			where         string
			exits, closes []string // the calls after that one
			goes          bool     // the client goes on after runtime.Goexit
		}{
			{"connect", []string{"error"}, []string{"disconnect"}, false},
			{"handler", []string{"error", "event"}, []string{"error", "disconnect"}, true},
			{"error", []string{"event"}, []string{"disconnect"}, true},
			{"event", []string{"error"}, []string{"disconnect"}, true},
			{"disconnect", nil, nil, false},
		} {
			for _, exit := range []bool{true, false} {
				t.Run(fmt.Sprint(tc.where, " ", map[bool]string{true: "Goexit", false: "Close"}[exit]), func(t *testing.T) {
					f := start(t, tr, engineio.Options{})
					act, want := runtime.Goexit, tc.exits
					if !exit {
						act, want = func() { _ = f.cl.Close() }, tc.closes
					}
					calls := interfere(f, tc.where, act)
					leave := f.blocks("block") // so all events wait when the first of them runs
					p := f.join("a")
					if tc.where != "connect" {
						p.send(`2["block"]`)
						p.send(`27["fail"]`)
						p.send(`2["e"]`)
						f.synced(p)
						if tc.where == "disconnect" {
							p.ends("1")
							require.Equal(t, "closed", p.next())
						}
					}
					close(leave)
					for call := ""; call != tc.where; {
						call = receive(t, calls)
					}
					calls.expect(t, want...)
					f.rested(calls)
					if exit && tc.goes {
						if tc.where != "event" {
							require.Equal(t, `37[{"code":"internal_error","message":"internal error"}]`, p.next())
						}
						require.True(t, f.cl.Connected())
						require.NoError(t, f.cl.Close())
						calls.expect(t, "disconnect")
					}
					f.ended()
					f.rested(calls)
					p = f.connect("b") // the client works
					calls.expect(t, "connect")
					p.send(`2["e"]`)
					calls.expect(t, "event")
				})
			}
		}

		for _, exit := range []bool{true, false} {
			name := map[bool]string{true: "Goexit", false: "Close"}[exit]
			act := func(f *fixture) func() {
				if exit {
					return runtime.Goexit
				}
				return func() { _ = f.cl.Close() }
			}

			t.Run("log handler of the worker, "+name, func(t *testing.T) {
				f := start(t, tr, engineio.Options{})
				f.log.watch("socketio: handler error", act(f))
				calls := f.watch()
				f.cl.OnError(nil)
				f.handle("fail", func(context.Context, socketio.Endpoint, socketio.RawEvent) error { return errPrivate })
				p := f.connect("a")
				p.ends(`2["fail"]`)
				p.ends(`2["e"]`)
				if !exit {
					calls.expect(t, "connect")
					require.Equal(t, "1", p.next())
					calls.expect(t, "disconnect: "+clientDisconnect)
					f.ended()
					return
				}
				calls.expect(t, "connect", "event")
				f.synced(p)
			})

			t.Run("log handler of the reader, "+name, func(t *testing.T) {
				f := start(t, tr, engineio.Options{}, WithReconnection(false))
				f.log.watch("socketio: packet dropped", act(f))
				calls := f.watch()
				p := f.connect("a")
				calls.expect(t, "connect")
				p.ends("30[]")
				if exit {
					calls.expect(t, "disconnect: transport error")
				} else {
					require.Equal(t, "1", p.next())
					calls.expect(t, "disconnect: "+clientDisconnect)
				}
				require.Equal(t, "closed", p.next())
				f.ended()
				f.log.watch("", nil)
				f.synced(f.connect("b"))
			})

			t.Run("log handler of a violation, "+name, func(t *testing.T) {
				f := start(t, tr, engineio.Options{}, WithReconnection(false))
				f.log.watch("socketio: unhandled error", act(f))
				calls := f.watch()
				p := f.connect("a")
				p.ends("nonsense")
				calls.expect(t, "connect", "disconnect: "+parseError)
				require.Equal(t, "closed", p.next())
				f.ended()
				f.log.watch("", nil)
				f.synced(f.connect("b"))
			})
		}
	})

	t.Run("log handler of an emit", func(t *testing.T) {
		g := &gated{Transport: websocket.Default}
		g.shut()()
		f := start(t, g, engineio.Options{}, WithWriteBufferSize(1), WithReconnection(false))
		p := f.connect("a")
		f.queued(0)
		t.Cleanup(g.shut())
		f.log.watch("socketio: unhandled error", runtime.Goexit)
		require.NoError(t, f.cl.SendPacket(bg, event(`["written"]`)))
		f.taken(0) // the writer has it, and it takes no place
		require.NoError(t, f.cl.SendPacket(bg, event(`["one"]`)))
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = f.cl.RequestAck(bg, event(`["two"]`))
		}()
		receive(t, done)
		f.ended()
		f.pendingAcks(0)
		require.Equal(t, "closed", p.next())
	})

	for _, exit := range []bool{true, false} {
		t.Run(fmt.Sprint("log handler of the dial, Goexit ", exit), func(t *testing.T) {
			f := start(t, nil, engineio.Options{})
			f.cl.dialer.Transports = []transport.Transport{failing{}, failing{}}
			f.log.watch("engineio: transport dial failed", func() {
				if exit {
					runtime.Goexit()
				}
				_ = f.cl.Close()
			})
			want := socketio.ErrSocketClosed
			if exit {
				want = errDialExited
			}
			require.ErrorIs(t, f.cl.Connect(bg), want)
			f.ended()
		})
	}

	t.Run("transport", func(t *testing.T) {
		f := start(t, exiting{}, engineio.Options{})
		require.ErrorContains(t, f.cl.Connect(bg), "ended its goroutine")
		f.ended()
	})
}

// failing is a transport that never connects, and exiting one whose Dial ends its goroutine.
type (
	failing struct{ transport.Transport }
	exiting struct{ transport.Transport }
)

func (failing) Name() string { return "failing" }
func (failing) Dial(*url.URL, http.Header) (transport.Conn, error) {
	return nil, errPrivate
}
func (exiting) Name() string { return "exiting" }
func (exiting) Dial(*url.URL, http.Header) (transport.Conn, error) {
	runtime.Goexit()
	return nil, nil
}

// lateConn is a connection whose Close returns when leave is closed.
type lateConn struct {
	engineConn
	entered, leave chan struct{}
}

func (c *lateConn) Close() error {
	close(c.entered)
	<-c.leave
	return nil
}

// stuckClose is a transport whose connections close when leave is closed.
type stuckClose struct {
	transport.Transport
	entered, leave chan struct{}
}

func (s *stuckClose) Dial(u *url.URL, header http.Header) (transport.Conn, error) {
	conn, err := s.Transport.Dial(u, header)
	if err != nil {
		return nil, err
	}
	return &stuckConn{conn, s}, nil
}

type stuckConn struct {
	transport.Conn
	s *stuckClose
}

func (c *stuckConn) Close() error {
	c.s.entered <- struct{}{}
	<-c.s.leave
	return c.Conn.Close()
}
