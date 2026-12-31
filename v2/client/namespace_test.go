package client

import (
	"context"
	"encoding/json"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// watched registers callbacks and a handler for "e" on s, which do nothing but report.
func watched(t *testing.T, s *Socket) calls {
	t.Helper()
	c := make(calls, 4096)
	s.OnConnect(func(_ context.Context, got *Socket) error { c <- "connect" + other(got, s); return nil })
	s.OnDisconnect(func(_ context.Context, got *Socket, reason string) { c <- "disconnect: " + reason + other(got, s) })
	s.OnError(func(_ context.Context, got *Socket, err error) { c <- "error: " + err.Error() + other(got, s) })
	require.NoError(t, s.RegisterEvent("e", func(_ context.Context, to socketio.Endpoint, e socketio.RawEvent) error {
		text := "event" + other(to, s)
		for _, v := range e.Args.Values {
			text += " " + string(v)
		}
		c <- text
		return nil
	}))
	return c
}

// other marks a callback that gets something else than its socket.
func other(got socketio.Endpoint, want *Socket) string {
	if got == socketio.Endpoint(want) {
		return ""
	}
	return " of another"
}

// connects starts a Connect and returns the channel of its result.
func connects(ctx context.Context, s *Socket) chan error {
	result := make(chan error, 1)
	go func() { result <- s.Connect(ctx) }()
	return result
}

// prefix is the namespace of s in an envelope.
func prefix(s *Socket) string {
	if s.Name() == "/" {
		return ""
	}
	return s.Name() + ","
}

// ack acknowledges the CONNECT of s.
func (p *peer) ack(s *Socket, id string) {
	p.t.Helper()
	p.send(`0` + prefix(s) + `{"sid":"` + id + `"}`)
}

// open connects s on the open session of p.
func (p *peer) open(s *Socket, id string) {
	p.t.Helper()
	result := connects(bg, s)
	require.Equal(p.t, "0"+prefix(s), p.next())
	p.ack(s, id)
	require.NoError(p.t, receive(p.t, result))
	require.Equal(p.t, socketio.SocketID(id), s.ID())
}

// works makes a request on each socket. The answers prove that the client has handled everything that
// p has sent before, and that it has sent nothing else.
func (p *peer) works(sockets ...*Socket) {
	p.t.Helper()
	for _, s := range sockets {
		done := make(chan error, 1)
		go func() {
			_, err := s.RequestAck(bg, event(`["sync"]`))
			done <- err
		}()
		text := p.next()
		id, ok := strings.CutSuffix(text, `["sync"]`)
		require.True(p.t, ok && strings.HasPrefix(id, "2"+prefix(s)), text)
		p.send("3" + id[1:] + "[]")
		require.NoError(p.t, receive(p.t, done))
	}
}

// closed requires that s has ended.
func closed(t *testing.T, s *Socket) {
	t.Helper()
	require.False(t, s.Connected())
	require.Empty(t, s.ID())
	require.ErrorIs(t, s.SendPacket(bg, event(`["late"]`)), socketio.ErrSocketClosed)
	_, err := s.RequestAck(bg, event(`["late"]`))
	require.ErrorIs(t, err, socketio.ErrSocketClosed)
}

// rest waits until the worker of s has nothing left to do and requires that it has made no further
// call and counts nothing.
func rest(t *testing.T, s *Socket, c calls) {
	t.Helper()
	require.Eventually(t, func() bool {
		s.c.mu.Lock()
		defer s.c.mu.Unlock()
		return !s.working
	}, waitFor, time.Millisecond)
	select {
	case call := <-c:
		t.Fatalf("another call: %s", call)
	default:
	}
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	require.Zero(t, s.events)
	require.Zero(t, s.bytes)
	require.Zero(t, s.requests)
}

// waits waits until n calls of Connect wait for s.
func waits(t *testing.T, s *Socket, n int) {
	t.Helper()
	require.Eventually(t, func() bool {
		s.c.mu.Lock()
		defer s.c.mu.Unlock()
		return s.attempt != nil && s.attempt.calls == n
	}, waitFor, time.Millisecond)
}

// idle requires that the client has no session, dial or reconnection.
func (f *fixture) idle() {
	f.t.Helper()
	f.cl.mu.Lock()
	defer f.cl.mu.Unlock()
	require.Nil(f.t, f.cl.link)
	require.Nil(f.t, f.cl.ses)
}

// TestSockets: several namespaces on one connection (docs/ROADMAP.md, 2.3F).
func TestSockets(t *testing.T) {
	t.Run("names", socketNames)
	t.Run("shared dial", sharedDial)
	t.Run("SetAuth", socketAuth)
	t.Run("budgets", socketBudgets)
	t.Run("callbacks", socketCallbacks)
	t.Run("churn", socketChurn)
	t.Run("loss in Connect", lossInConnect)
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		for name, test := range map[string]func(*testing.T, transport.Transport){
			"server": socketServer, "server that blocks": blockedServer, "restart": socketRestart,
			"one ends": oneEnds, "last one": lastEnds, "given up": givenUp, "given up and lost": givenUpAndLost,
			"DISCONNECT for an answer": disconnectAnswers,
			"timeout":                  socketTimeout, "reconnection": socketReconnection, "all end": allEnd,
		} {
			t.Run(name, func(t *testing.T) { test(t, tr) })
		}
	})
}

func socketNames(t *testing.T) {
	f := start(t, nil, engineio.Options{})
	b := f.cl.Socket("b")
	require.Equal(t, "/b", b.Name())
	require.Same(t, b, f.cl.Socket("/b"))
	base := f.cl.Socket("")
	require.Equal(t, "/", base.Name())
	require.Same(t, base, f.cl.Socket("/"))
	require.False(t, b.Connected())
	require.NoError(t, b.Disconnect(), "a new socket")
	require.NoError(t, b.SendPacket(bg, event(`["held"]`)), "which has not ended")
	f.idle()

	var wg sync.WaitGroup
	same := make([]*Socket, 8)
	for i := range same {
		wg.Go(func() { same[i] = f.cl.Socket("/same") })
	}
	wg.Wait()
	for _, s := range same {
		require.Same(t, same[0], s)
	}

	for _, name := range []string{"/a,b", "/a?b,"} {
		bad := f.cl.Socket(name)
		require.ErrorContains(t, bad.Connect(bg), "cannot be the name of a namespace")
		require.NoError(t, bad.Disconnect())
	}
	f.idle()

	// The methods of Client and those of the socket of its namespace set the same callbacks.
	calls := watched(t, base)
	require.ErrorIs(t, f.cl.RegisterEvent("e", func(context.Context, socketio.Endpoint, socketio.RawEvent) error { return nil }), errAlreadyRegistered)
	require.ErrorIs(t, b.RegisterEvent("e", nil), errNilHandler)
	p := f.connect("a")
	require.Equal(t, socketio.SocketID("a"), base.ID())
	require.True(t, base.Connected())
	calls.expect(t, "connect")
	f.cl.OnDisconnect(func(_ context.Context, cl *Client, reason string) { calls <- fmt.Sprint(cl == f.cl, " ", reason) })
	p.send(`2["e"]`)
	calls.expect(t, "event")
	require.NoError(t, base.Disconnect())
	calls.expect(t, "true "+clientDisconnect)
	require.Equal(t, "1", p.next())
	require.Equal(t, "closed", p.next())
	f.ended()
	require.NoError(t, base.Disconnect(), "a second call")

	p, result := f.dialed()
	base.OnDisconnect(nil)
	p.ack(base, "b")
	require.NoError(t, receive(t, result))
	calls.expect(t, "connect")
	require.NoError(t, f.cl.Close())
	rest(t, base, calls)
}

// trio connects "/", "/b" and "/c" on one session.
func trio(t *testing.T, f *fixture) (p *peer, sockets []*Socket, called []calls) {
	t.Helper()
	for _, name := range []string{"/", "/b", "/c"} {
		s := f.cl.Socket(name)
		sockets, called = append(sockets, s), append(called, watched(t, s))
	}
	p = f.connect("a")
	p.open(sockets[1], "b")
	p.open(sockets[2], "c")
	for _, c := range called {
		c.expect(t, "connect")
	}
	require.Empty(t, f.peers, "one session")
	return p, sockets, called
}

// Each end of a namespace leaves the other ones and the session.
func oneEnds(t *testing.T, tr transport.Transport) {
	f := start(t, tr, engineio.Options{})
	p, sockets, called := trio(t, f)
	b, calls := sockets[1], called[1]
	for i, tc := range []struct {
		name string
		end  func()
		want string
	}{
		{"DISCONNECT", func() { p.send("1/b,") }, "disconnect: " + serverDisconnect},
		{"Disconnect", func() { require.NoError(t, b.Disconnect()) }, "disconnect: " + clientDisconnect},
	} {
		request := make(chan error, 1)
		go func() {
			_, err := b.RequestAck(bg, event(`["wait"]`))
			request <- err
		}()
		require.Contains(t, p.next(), `["wait"]`, tc.name)
		tc.end()
		require.ErrorIs(t, receive(t, request), socketio.ErrSocketClosed, tc.name)
		if tc.name == "Disconnect" {
			require.Equal(t, "1/b,", p.next())
		}
		calls.expect(t, tc.want)
		closed(t, b)
		p.works(sockets[0], sockets[2])
		p.open(b, fmt.Sprint("b", i))
		calls.expect(t, "connect")
		p.works(sockets...)
	}

	require.NoError(t, b.Disconnect())
	require.Equal(t, "1/b,", p.next())
	calls.expect(t, "disconnect: "+clientDisconnect)
	result := connects(bg, b)
	require.Equal(t, "0/b,", p.next())
	p.send(`4/b,{"message":"no","data":1}`)
	var refusal *socketio.ConnectError
	require.ErrorAs(t, receive(t, result), &refusal)
	require.Equal(t, "no", refusal.Message)
	require.JSONEq(t, "1", string(refusal.Data))
	calls.expect(t, "error: no")
	closed(t, b)
	p.works(sockets[0], sockets[2])

	b.OnConnect(func(context.Context, *Socket) error { return errPrivate })
	p.open2(b, "b9")
	require.Equal(t, "1/b,", p.next())
	calls.expect(t, "error: private")
	closed(t, b)
	p.works(sockets[0], sockets[2])

	rest(t, sockets[0], called[0])
	rest(t, b, calls)
	rest(t, sockets[2], called[2])
	require.Empty(t, f.peers)
}

// open2 is open for a socket that can end at once.
func (p *peer) open2(s *Socket, id string) {
	p.t.Helper()
	result := connects(bg, s)
	require.Equal(p.t, "0"+prefix(s), p.next())
	p.ack(s, id)
	require.NoError(p.t, receive(p.t, result))
}

// The session ends with the last namespace, whichever end it has.
func lastEnds(t *testing.T, tr transport.Transport) {
	for _, last := range []string{"Disconnect", "DISCONNECT", "CONNECT_ERROR"} {
		t.Run(last, func(t *testing.T) {
			f := start(t, tr, engineio.Options{})
			p, sockets, called := trio(t, f)
			require.NoError(t, sockets[0].Disconnect())
			require.Equal(t, "1", p.next())
			p.works(sockets[1:]...)
			c := sockets[2]
			if last == "CONNECT_ERROR" {
				require.NoError(t, c.Disconnect())
				require.Equal(t, "1/c,", p.next())
				result := connects(bg, c)
				require.Equal(t, "0/c,", p.next())
				require.NoError(t, sockets[1].Disconnect())
				require.Equal(t, "1/b,", p.next())
				p.ends(`4/c,{"message":"no"}`)
				require.EqualError(t, receive(t, result), "no")
			} else {
				require.NoError(t, sockets[1].Disconnect())
				require.Equal(t, "1/b,", p.next())
				p.works(c)
				if last == "Disconnect" {
					require.NoError(t, c.Disconnect())
					require.Equal(t, "1/c,", p.next())
				} else {
					p.ends("1/c,")
				}
			}
			require.Equal(t, "closed", p.next())
			for _, s := range sockets {
				require.Eventually(t, func() bool { return !s.Connected() }, waitFor, time.Millisecond)
				closed(t, s)
			}
			f.idle()
			called[0].expect(t, "disconnect: "+clientDisconnect)

			// The next Connect dials.
			result := connects(bg, c)
			p = receive(t, f.peers)
			require.Equal(t, "0/c,", p.next())
			p.ack(c, "d")
			require.NoError(t, receive(t, result))
			p.works(c)
			require.False(t, f.cl.Connected())
		})
	}
}

// A DISCONNECT in place of the ack answers the CONNECT, also one that the socket has given up, so the
// next CONNECT does not wait. The session goes on for the other namespace.
func disconnectAnswers(t *testing.T, tr transport.Transport) {
	for _, gaveUp := range []bool{false, true} {
		t.Run(fmt.Sprint("given up ", gaveUp), func(t *testing.T) {
			f := start(t, tr, engineio.Options{})
			a, b := f.cl.Socket("/"), f.cl.Socket("/b")
			p := f.connect("a")
			result := connects(bg, b)
			require.Equal(t, "0/b,", p.next())
			if gaveUp {
				require.NoError(t, b.Disconnect())
			}
			p.send("1/b,")
			require.ErrorIs(t, receive(t, result), socketio.ErrSocketClosed)
			p.works(a)
			p.open(b, "b")
			p.works(a, b)
			require.Empty(t, f.peers)
		})
	}
}

// A socket that ends before the answer to its CONNECT sends nothing, and its next CONNECT waits for
// that answer.
func givenUp(t *testing.T, tr transport.Transport) {
	for _, how := range []string{"Disconnect", "ctx", "WithTimeout"} {
		for _, accepted := range []bool{true, false} {
			t.Run(fmt.Sprint(how, ", accepted ", accepted), func(t *testing.T) {
				f := start(t, tr, engineio.Options{})
				a, b := f.cl.Socket("/"), f.cl.Socket("/b")
				calls := watched(t, b)
				p := f.connect("a")
				giveUp := func() {
					t.Helper()
					ctx, cancel := context.WithCancel(bg)
					defer cancel()
					want := socketio.ErrSocketClosed
					if how == "WithTimeout" {
						want = ErrConnectTimeout
						f.timeout(20 * time.Millisecond)
					}
					result := connects(ctx, b)
					require.Equal(t, "0/b,", p.next())
					err := b.SendPacket(bg, event(`["discarded"]`))
					if how != "WithTimeout" { // which can be over by now
						require.NoError(t, err)
					}
					switch how {
					case "Disconnect":
						require.NoError(t, b.Disconnect())
					case "ctx":
						want = context.Canceled
						cancel()
					}
					require.ErrorIs(t, receive(t, result), want)
					f.timeout(defaultTimeout)
					closed(t, b)
					f.queued(0)
				}
				answer := func() {
					if accepted {
						p.ack(b, "old")
						require.Equal(t, "1/b,", p.next())
					} else {
						p.send(`4/b,{"message":"old"}`)
					}
				}

				giveUp()
				p.works(a) // which sends nothing for b
				p.send(`2/b,["e"]`)
				answer()
				p.works(a)
				closed(t, b)
				p.open(b, "b1") // at once, because nothing is unanswered
				calls.expect(t, "connect")
				require.NoError(t, b.Disconnect())
				require.Equal(t, "1/b,", p.next())
				calls.expect(t, "disconnect: "+clientDisconnect)

				waiting := connects(bg, f.cl.Socket("/other")) // another CONNECT does not wait
				require.Equal(t, "0/other,", p.next())
				p.ack(f.cl.Socket("/other"), "o")
				require.NoError(t, receive(t, waiting))

				giveUp()
				gone := connects(bg, b)
				waits(t, b, 1)
				p.works(a) // no CONNECT for b yet
				require.NoError(t, b.Disconnect())
				require.ErrorIs(t, receive(t, gone), socketio.ErrSocketClosed)
				result := connects(bg, b)
				waits(t, b, 1)
				require.NoError(t, b.SendPacket(bg, event(`["next"]`)))
				p.send(`2/b,["e"]`)
				p.works(a)
				answer()
				require.Equal(t, "0/b,", p.next())
				p.ack(b, "b2")
				require.NoError(t, receive(t, result))
				require.Equal(t, socketio.SocketID("b2"), b.ID())
				require.Equal(t, `2/b,["next"]`, p.next())
				p.works(b, a)
				calls.expect(t, "connect")
				rest(t, b, calls)
				want := []string{"DEBUG socketio: packet dropped nsp=/b type=EVENT"}
				if !accepted {
					want = append(want, "DEBUG socketio: packet dropped nsp=/b type=CONNECT_ERROR")
				}
				f.logged(append(want, want...)...)
				require.Empty(t, f.peers)
			})
		}
	}
}

// timeout changes WithTimeout.
func (f *fixture) timeout(d time.Duration) {
	f.cl.mu.Lock()
	defer f.cl.mu.Unlock()
	f.cl.options.timeout = d
}

// The next session has no unanswered CONNECT, so a Connect that waits for the answer sends its own there.
func givenUpAndLost(t *testing.T, tr transport.Transport) {
	f := start(t, tr, engineio.Options{}, at(time.Millisecond))
	b := f.cl.Socket("/b")
	p := f.connect("a")
	first := connects(bg, b)
	require.Equal(t, "0/b,", p.next())
	require.NoError(t, b.Disconnect())
	require.ErrorIs(t, receive(t, first), socketio.ErrSocketClosed)
	second := connects(bg, b)
	waits(t, b, 1)
	require.NoError(t, p.conn.Close())
	p = f.reconnected("a2")
	require.Equal(t, "0/b,", p.next())
	p.ack(b, "b2")
	require.NoError(t, receive(t, second))
	p.works(b, f.cl.Socket("/"))
}

// WithTimeout bounds each Connect on its own.
func socketTimeout(t *testing.T, tr transport.Transport) {
	f := start(t, tr, engineio.Options{})
	a, b := f.cl.Socket("/"), f.cl.Socket("/b")
	p, result := f.dialed()
	f.timeout(20 * time.Millisecond)
	late := connects(bg, b)
	require.Equal(t, "0/b,", p.next())
	require.ErrorIs(t, receive(t, late), ErrConnectTimeout)
	closed(t, b)
	p.ack(a, "a")
	require.NoError(t, receive(t, result))
	p.works(a)
}

// The dial belongs to every socket that waits for it.
func sharedDial(t *testing.T) {
	blocked := func(t *testing.T) (f *fixture, release func()) {
		d := &diverted{Transport: websocket.Default}
		f = start(t, d, engineio.Options{})
		opened := make(chan struct{})
		release = sync.OnceFunc(func() { close(opened) })
		t.Cleanup(release)
		d.by(func() (transport.Conn, error) { <-opened; return nil, nil })
		return f, release
	}
	t.Run("one leaves", func(t *testing.T) {
		f, release := blocked(t)
		a, b := f.cl.Socket("/"), f.cl.Socket("/b")
		ctx, cancel := context.WithCancel(bg)
		first := connects(ctx, a) // which starts the dial
		waits(t, a, 1)
		second := connects(bg, b)
		waits(t, b, 1)
		cancel()
		require.ErrorIs(t, receive(t, first), context.Canceled)
		closed(t, a)
		release()
		p := receive(t, f.peers)
		require.Equal(t, "0/b,", p.next())
		p.ack(b, "b")
		require.NoError(t, receive(t, second))
		p.works(b)
		p.open(a, "a")
		require.Empty(t, f.peers)
	})
	t.Run("all leave", func(t *testing.T) {
		f, release := blocked(t)
		a, b := f.cl.Socket("/"), f.cl.Socket("/b")
		first, second := connects(bg, a), connects(bg, b)
		waits(t, a, 1)
		waits(t, b, 1)
		require.NoError(t, a.Disconnect())
		require.NoError(t, b.Disconnect())
		require.ErrorIs(t, receive(t, first), socketio.ErrSocketClosed)
		require.ErrorIs(t, receive(t, second), socketio.ErrSocketClosed)
		f.idle()
		release()
	})
	t.Run("fails", func(t *testing.T) {
		d := &diverted{Transport: websocket.Default}
		f := start(t, d, engineio.Options{})
		a, b, c := f.cl.Socket("/"), f.cl.Socket("/b"), f.cl.Socket("/c")
		require.NoError(t, c.SendPacket(bg, event(`["held"]`)))
		fail := make(chan struct{})
		d.by(func() (transport.Conn, error) { <-fail; return nil, errPrivate })
		first, second := connects(bg, a), connects(bg, b)
		waits(t, a, 1)
		waits(t, b, 1)
		close(fail)
		require.ErrorIs(t, receive(t, first), errPrivate)
		require.ErrorIs(t, receive(t, second), errPrivate)
		closed(t, a)
		closed(t, b)
		f.idle()
		d.up()
		result := connects(bg, c)
		p := receive(t, f.peers)
		require.Equal(t, "0/c,", p.next())
		p.ack(c, "c")
		require.NoError(t, receive(t, result))
		require.Equal(t, `2/c,["held"]`, p.next(), "a socket without a Connect has not ended")
		p.works(c)
	})
	t.Run("session lost before the first ack", func(t *testing.T) {
		f := start(t, nil, engineio.Options{})
		a, b := f.cl.Socket("/"), f.cl.Socket("/b")
		p, first := f.dialed()
		second := connects(bg, b)
		require.Equal(t, "0/b,", p.next())
		require.NoError(t, p.conn.Close())
		require.ErrorIs(t, receive(t, first), socketio.ErrSocketClosed)
		require.ErrorIs(t, receive(t, second), socketio.ErrSocketClosed)
		closed(t, a)
		closed(t, b)
		f.idle()
	})
}

// One loop reconnects every socket that is wanted.
func socketReconnection(t *testing.T, tr transport.Transport) {
	f := start(t, tr, engineio.Options{}, at(time.Millisecond), WithAuth(json.RawMessage(`{"n":1}`)))
	steps := f.observe()
	reached, resume := make(chan struct{}), make(chan struct{})
	f.cl.OnReconnectAttempt(func(n int) {
		steps <- fmt.Sprint("attempt ", n)
		reached <- struct{}{}
		<-resume
	})
	a, b, c, d, e := f.cl.Socket("/"), f.cl.Socket("/b"), f.cl.Socket("/c"), f.cl.Socket("/d"), f.cl.Socket("/e")
	b.SetAuth(json.RawMessage(`{"n":2}`))
	calls, callsD := watched(t, b), watched(t, d)
	result := connects(bg, a)
	p := receive(t, f.peers)
	require.Equal(t, `0{"n":1}`, p.next())
	p.ack(a, "a")
	require.NoError(t, receive(t, result))
	result = connects(bg, b)
	require.Equal(t, `0/b,{"n":2}`, p.next())
	p.ack(b, "b")
	require.NoError(t, receive(t, result))
	p.open(d, "d")
	result = connects(bg, e) // its CONNECT is lost with the session
	require.Equal(t, "0/e,", p.next())

	lost := f.ctx()
	require.NoError(t, p.conn.Close())
	receive(t, lost.Done())
	receive(t, reached)
	calls.expect(t, "connect")
	require.Contains(t, receive(t, calls), "disconnect: transport ")
	// The wait of a Connect ends, and its socket stays wanted.
	for _, s := range []*Socket{b, c} {
		ctx, cancel := context.WithCancel(bg)
		waiting := connects(ctx, s)
		waits(t, s, 1)
		cancel()
		require.ErrorIs(t, receive(t, waiting), context.Canceled)
		require.NoError(t, s.SendPacket(bg, event(`["held"]`)))
	}
	require.NoError(t, d.Disconnect())
	closed(t, d)
	b.SetAuth(json.RawMessage(`{"n":3}`))
	resume <- struct{}{}
	p = receive(t, f.peers)
	want := map[string]*Socket{`0{"n":1}`: a, `0/b,{"n":3}`: b, "0/c,": c, "0/e,": e}
	for len(want) > 0 {
		text := p.next()
		s := want[text]
		require.NotNil(t, s, text)
		delete(want, text)
		p.ack(s, "2"+s.Name())
	}
	require.NoError(t, receive(t, result))
	require.Equal(t, `2/b,["held"]`, p.next())
	require.Equal(t, `2/c,["held"]`, p.next())
	p.works(a, b, c, e)
	require.Equal(t, socketio.SocketID("2/c"), c.ID())
	steps.expect(t, "attempt 1", "open 1")
	require.Empty(t, steps)
	calls.expect(t, "connect")
	callsD.expect(t, "connect")
	require.Contains(t, receive(t, callsD), "disconnect: transport ")
	rest(t, d, callsD)

	// The loop ends with the last socket.
	lost = f.ctx()
	require.NoError(t, p.conn.Close())
	receive(t, lost.Done())
	receive(t, reached)
	for _, s := range []*Socket{a, b, c, e} {
		require.NoError(t, s.Disconnect())
		closed(t, s)
	}
	f.idle()
	resume <- struct{}{}
	require.Empty(t, f.peers)
}

// A first Connect whose session is lost after another namespace was acknowledged waits for the
// reconnection: WithTimeout does not bound it any more, and the end of its ctx leaves its socket wanted.
func lossInConnect(t *testing.T) {
	f := start(t, nil, engineio.Options{}, at(time.Millisecond))
	resume := make(chan struct{})
	f.cl.OnReconnectAttempt(func(int) { <-resume })
	p := f.connect("a")
	b, c := f.cl.Socket("/b"), f.cl.Socket("/c")
	ctx, cancel := context.WithCancel(bg)
	left := connects(ctx, b)
	require.Equal(t, "0/b,", p.next())
	waiting := connects(bg, c)
	require.Equal(t, "0/c,", p.next())
	f.drop(p)
	f.cl.mu.Lock()
	a := c.attempt
	f.cl.mu.Unlock()
	require.False(t, c.expire(a), "as at the end of WithTimeout")
	cancel()
	require.ErrorIs(t, receive(t, left), context.Canceled)
	require.NoError(t, b.SendPacket(bg, event(`["held"]`)), "still wanted")
	resume <- struct{}{}
	p = f.reconnected("a2")
	for range 2 {
		s := map[string]*Socket{"0/b,": b, "0/c,": c}[p.next()]
		require.NotNil(t, s)
		p.ack(s, "2")
	}
	require.NoError(t, receive(t, waiting))
	require.Equal(t, `2/b,["held"]`, p.next())
	p.works(f.cl.Socket("/"), b, c)
}

// What ends every socket.
func allEnd(t *testing.T, tr transport.Transport) {
	t.Run("Close", func(t *testing.T) {
		f := start(t, tr, engineio.Options{})
		p, sockets, called := trio(t, f)
		waiting := connects(bg, f.cl.Socket("/d"))
		require.Equal(t, "0/d,", p.next())
		require.NoError(t, sockets[1].SendPacket(bg, event(`["last"]`)))
		require.NoError(t, f.cl.Close())
		require.ErrorIs(t, receive(t, waiting), socketio.ErrSocketClosed)
		for _, want := range []string{`2/b,["last"]`, "1", "1/b,", "1/c,", "closed"} {
			require.Equal(t, want, p.next())
		}
		for i, s := range sockets {
			closed(t, s)
			called[i].expect(t, "disconnect: "+clientDisconnect)
			rest(t, s, called[i])
		}
		f.idle()
	})
	t.Run("Close without a Connect", func(t *testing.T) {
		f := start(t, tr, engineio.Options{}, WithWriteBufferSize(4))
		fresh := f.cl.Socket("/fresh")
		hold := func() chan error {
			t.Helper()
			request := make(chan error, 1)
			go func() {
				_, err := fresh.RequestAck(bg, event(`["wait"]`))
				request <- err
			}()
			require.NoError(t, fresh.SendPacket(bg, event(`["held"]`)))
			f.queued(2)
			return request
		}
		request := hold()
		require.NoError(t, f.cl.Close(), "without effect on a new client")
		f.queued(2)
		p := f.connect("a")
		require.NoError(t, f.cl.Close())
		require.ErrorIs(t, receive(t, request), socketio.ErrSocketClosed)
		require.Equal(t, "1", p.next())
		require.Equal(t, "closed", p.next())
		closed(t, fresh)
		f.queued(0)

		// Also when the client has ended before.
		fresh = f.cl.Socket("/fresh2")
		request = hold()
		require.NoError(t, f.cl.Close())
		require.ErrorIs(t, receive(t, request), socketio.ErrSocketClosed)
		f.queued(0)

		result := connects(bg, fresh) // connects it as any other
		p = receive(t, f.peers)
		require.Equal(t, "0/fresh2,", p.next())
		p.ack(fresh, "b")
		require.NoError(t, receive(t, result))
		p.works(fresh)
	})
	t.Run("loss without reconnection", func(t *testing.T) {
		f := start(t, tr, engineio.Options{}, WithReconnection(false))
		p, sockets, called := trio(t, f)
		require.NoError(t, p.conn.Close())
		for i, s := range sockets {
			require.Contains(t, receive(t, called[i]), "disconnect: transport ")
			closed(t, s)
		}
		f.idle()
	})
	t.Run("OnReconnectFailed", func(t *testing.T) {
		d := &diverted{Transport: tr}
		f := start(t, d, engineio.Options{}, at(time.Millisecond), WithReconnectionAttempts(2))
		p, sockets, called := trio(t, f)
		steps := f.observe()
		d.down()
		require.NoError(t, p.conn.Close())
		for _, step := range []string{"attempt 1", "", "attempt 2", "", "failed"} {
			if got := receive(t, steps); step != "" {
				require.Equal(t, step, got)
			} else {
				require.Contains(t, got, "error: ")
			}
		}
		for i, s := range sockets {
			require.Contains(t, receive(t, called[i]), "disconnect: transport ")
			closed(t, s)
			rest(t, s, called[i])
		}
		f.idle()
		require.Empty(t, steps)
	})
}

func socketAuth(t *testing.T) {
	f := start(t, nil, engineio.Options{}, at(time.Millisecond), WithAuth(json.RawMessage(`{"n":1}`)))
	a, b := f.cl.Socket("/"), f.cl.Socket("/b")
	calls := watched(t, b)
	a.SetAuth(nil)
	p := f.connect("a")
	for _, bad := range []string{`"secret"`, `{"secret"`, `{"secret":"` + strings.Repeat("x", 1<<20) + `"}`} {
		b.SetAuth(json.RawMessage(bad))
		err := b.Connect(bg)
		require.ErrorContains(t, err, "SetAuth")
		require.NotContains(t, err.Error(), "secret")
	}
	require.NoError(t, b.SendPacket(bg, event(`["held"]`)), "which has not ended the socket")
	auth := json.RawMessage(`{"n":2}`)
	b.SetAuth(auth)
	auth[5] = '9'
	result := connects(bg, b)
	require.Equal(t, `0/b,{"n":2}`, p.next(), "a copy")
	b.SetAuth(json.RawMessage(`[]`)) // for the next one
	p.ack(b, "b")
	require.NoError(t, receive(t, result))
	require.Equal(t, `2/b,["held"]`, p.next())
	calls.expect(t, "connect")

	// The CONNECT of the reconnection cannot be sent, which ends that socket.
	require.NoError(t, p.conn.Close())
	p = f.reconnected("a2")
	calls.expect(t, "disconnect: "+transportClose, "error: "+errInvalidAuth.Error())
	closed(t, b)
	p.works(a)
	rest(t, b, calls)
	f.logged("DEBUG socketio: unhandled error nsp=/b err=" + errInvalidAuth.Error())

	// It is too late for the error of Connect to come at once, and nobody else wants the session.
	require.NoError(t, a.Disconnect())
	require.Equal(t, "1", p.next())
	b.SetAuth(nil)
	d := &diverted{Transport: websocket.Default}
	reached, resume := make(chan struct{}), make(chan struct{})
	d.by(func() (transport.Conn, error) { close(reached); <-resume; return nil, nil })
	f.cl.dialer.Transports = []transport.Transport{d}
	result = connects(bg, b)
	receive(t, reached)
	b.SetAuth(json.RawMessage(`[]`))
	close(resume)
	require.ErrorIs(t, receive(t, result), errInvalidAuth)
	calls.expect(t, "error: "+errInvalidAuth.Error())
	require.Equal(t, "closed", receive(t, f.peers).next())
	f.idle()
}

func socketBudgets(t *testing.T) {
	t.Run("outbound", func(t *testing.T) { // of all sockets together
		f := start(t, nil, engineio.Options{}, WithWriteBufferSize(2))
		a, b, c := f.cl.Socket("/"), f.cl.Socket("/b"), f.cl.Socket("/c")
		require.NoError(t, a.SendPacket(bg, event(`["a"]`)))
		require.NoError(t, b.SendPacket(bg, event(`["b"]`)))
		require.ErrorIs(t, c.SendPacket(bg, event(`["c"]`)), socketio.ErrWriteBufferFull)
		p := f.connect("a")
		require.Equal(t, `2["a"]`, p.next())
		f.queued(1)
		require.NoError(t, c.SendPacket(bg, event(`["c"]`)))
		p.open(b, "b")
		require.Equal(t, `2/b,["b"]`, p.next())
		p.open(c, "c")
		require.Equal(t, `2/c,["c"]`, p.next())
		f.queued(0)
		p.works(a, b, c)
	})
	t.Run("requests", func(t *testing.T) { // of each socket
		f := start(t, nil, engineio.Options{})
		a, b := f.cl.Socket("/"), f.cl.Socket("/b")
		p := f.connect("a")
		p.open(b, "b")
		results := make(chan error, maxPendingAcks)
		for range maxPendingAcks {
			go func() {
				_, err := b.RequestAck(bg, event(`["wait"]`))
				results <- err
			}()
		}
		for range maxPendingAcks {
			require.Contains(t, p.next(), `["wait"]`)
		}
		_, err := b.RequestAck(bg, event(`["wait"]`))
		require.ErrorIs(t, err, socketio.ErrTooManyPendingAcks)
		p.works(a)
		p.send("1/b,")
		for range maxPendingAcks {
			require.ErrorIs(t, receive(t, results), socketio.ErrSocketClosed)
		}
		p.works(a)
	})
	t.Run("events", func(t *testing.T) { // an overflow discards those of its socket only
		f := start(t, nil, engineio.Options{}, WithReconnection(false))
		p, sockets, called := trio(t, f)
		started, leave := make(chan struct{}), make(chan struct{})
		for _, s := range sockets[:2] {
			require.NoError(t, s.RegisterEvent("block", func(context.Context, socketio.Endpoint, socketio.RawEvent) error {
				started <- struct{}{}
				<-leave
				return nil
			}))
			p.send("2" + prefix(s) + `["block"]`)
			receive(t, started)
		}
		p.send(`2["e",1]`)
		p.send(`2["e",2]`)
		for range maxHandlerEvents {
			p.send(`2/b,["e"]`)
		}
		p.works(sockets...)
		p.send(`2/b,["e"]`)
		require.Equal(t, "closed", p.next())
		close(leave)
		called[0].expect(t, "event 1", "event 2", "disconnect: handler queue full")
		called[1].expect(t, "disconnect: handler queue full")
		called[2].expect(t, "disconnect: handler queue full")
		for i, s := range sockets {
			rest(t, s, called[i])
		}
		f.logged("WARN socketio: unhandled error nsp=/b err=client: handler queue full")
	})
	// A callback of one namespace emits in another one with its own ctx, and the session is lost in
	// that moment. The next connection makes the callback run again.
	t.Run("ctx of another namespace", func(t *testing.T) {
		f := start(t, nil, engineio.Options{}, at(time.Hour))
		b := f.cl.Socket("/b")
		p := f.connect("a")
		ctx, looked := f.ctx(), false
		err := b.SendPacket(hooked{ctx, func() error {
			err := ctx.Err()
			if !looked {
				looked = true
				f.drop(p)
			}
			return err
		}}, event(`["old"]`))
		require.ErrorIs(t, err, context.Canceled)
		f.cl.mu.Lock()
		defer f.cl.mu.Unlock()
		require.Empty(t, b.held)
	})
}

// Callbacks of one socket that block, end their goroutine or end a socket.
func socketCallbacks(t *testing.T) {
	t.Run("blocked", func(t *testing.T) {
		f := start(t, nil, engineio.Options{})
		p, sockets, called := trio(t, f)
		a, b := sockets[0], sockets[1]
		started, leave := make(chan struct{}), make(chan struct{})
		require.NoError(t, b.RegisterEvent("block", func(context.Context, socketio.Endpoint, socketio.RawEvent) error {
			close(started)
			<-leave
			return nil
		}))
		p.send(`2/b,["block"]`)
		p.send(`2/b,["e"]`)
		receive(t, started)
		p.send(`2["e",1]`)
		p.send(`2/c,["e",2]`)
		called[0].expect(t, "event 1")
		called[2].expect(t, "event 2")
		p.works(a, b, sockets[2])
		require.NoError(t, a.Disconnect())
		require.Equal(t, "1", p.next())
		called[0].expect(t, "disconnect: "+clientDisconnect)
		p.open(a, "a2")
		called[0].expect(t, "connect")
		require.Empty(t, called[1])
		close(leave)
		called[1].expect(t, "event")
	})

	for _, where := range []string{"connect", "handler", "error", "disconnect"} {
		for _, act := range []string{"Goexit", "Disconnect", "Close", "Disconnect and Connect"} {
			t.Run(act+" in "+where, func(t *testing.T) {
				f := start(t, nil, engineio.Options{})
				a, b := f.cl.Socket("/"), f.cl.Socket("/b")
				p := f.connect("a")
				seen, again, did := make(calls, 64), make(chan error, 1), false
				at := func(name string) {
					seen <- name
					if name != where || did {
						return
					}
					did = true
					switch act {
					case "Goexit":
						runtime.Goexit()
					case "Close":
						_ = f.cl.Close()
					default:
						_ = b.Disconnect()
						if act != "Disconnect" {
							again <- b.Connect(bg)
						}
					}
				}
				b.OnConnect(func(context.Context, *Socket) error { at("connect"); return nil })
				b.OnDisconnect(func(context.Context, *Socket, string) { at("disconnect") })
				b.OnError(func(context.Context, *Socket, error) { at("error") })
				require.NoError(t, b.RegisterEvent("fail", func(context.Context, socketio.Endpoint, socketio.RawEvent) error {
					at("handler")
					return errPrivate
				}))
				p.open2(b, "b")
				if where != "connect" {
					seen.expect(t, "connect")
					p.send(`2/b,["fail"]`)
					seen.expect(t, "handler")
				}
				switch where {
				case "handler":
					if act == "Goexit" {
						seen.expect(t, "error")
					}
				case "error":
					seen.expect(t, "error")
				case "disconnect":
					seen.expect(t, "error")
					p.send("1/b,")
					seen.expect(t, "disconnect")
				default:
					seen.expect(t, "connect")
				}
				if act == "Close" {
					if where != "disconnect" {
						require.Equal(t, "1", p.next())
						require.Equal(t, "1/b,", p.next())
					} else {
						require.Equal(t, "1", p.next())
					}
					require.Equal(t, "closed", p.next())
					closed(t, a)
					closed(t, b)
					f.idle()
					return
				}
				if act == "Goexit" {
					switch where {
					case "connect": // a failure of OnConnect
						seen.expect(t, "error")
						require.Equal(t, "1/b,", p.next())
						closed(t, b)
					case "disconnect":
						closed(t, b)
					default:
						p.works(b)
					}
					p.works(a)
					return
				}
				if where != "disconnect" {
					require.Equal(t, "1/b,", p.next())
				}
				if act == "Disconnect" {
					closed(t, b)
					p.works(a)
					return
				}
				require.Equal(t, "0/b,", p.next())
				p.ack(b, "b2")
				require.NoError(t, receive(t, again))
				p.works(a, b)
			})
		}
	}
}
