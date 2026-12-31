package socketio

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

const byServer = "server namespace disconnect"

func applied(n int) CommandResult { return CommandResult{LocalSockets: n} }

func TestCommands(t *testing.T) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		f := start(t, Options{})
		n, b := f.namespace("/"), f.namespace("/b")
		left, bLeft := f.onDisconnect(n), f.onDisconnect(b)
		var peers [4]*peer
		var s [4]*Socket
		for i := range peers {
			peers[i] = f.dial(tr)
			s[i] = f.connect(peers[i], "/")
		}
		elsewhere := f.connect(peers[1], "/b")
		require.NoError(t, elsewhere.Join("one"))
		require.NoError(t, s[0].Join("one", "two"))
		require.NoError(t, s[1].Join("two"))

		c := n.Commands()
		got, err := c.SocketsJoin(bg, BroadcastOptions{Rooms: []Room{"one", "two", s[2].ID()}, Except: []Room{s[0].ID()}}, []Room{"three", "four"})
		require.NoError(t, err)
		require.Equal(t, applied(2), got)
		got, err = c.SocketsLeave(bg, BroadcastOptions{}, []Room{"two", "four"})
		require.NoError(t, err)
		require.Equal(t, applied(4), got)
		for i, want := range [][]Room{{"one"}, {"three"}, {"three"}, {}} {
			require.Equal(t, want, roomsOf(s[i]), i)
		}
		require.Equal(t, []Room{"one"}, roomsOf(elsewhere))

		// The end of the socket: what it has sent comes first, and the session goes on.
		require.NoError(t, news.Emit(bg, s[2], "last"))
		got, err = c.DisconnectSockets(bg, BroadcastOptions{Rooms: []Room{"three"}, Except: []Room{s[1].ID()}}, false)
		require.NoError(t, err)
		require.Equal(t, applied(1), got)
		require.False(t, s[2].Connected())
		require.Empty(t, s[2].Rooms())
		require.Equal(t, "/ "+byServer, receive(t, left))
		require.Equal(t, `2["news","last"]`, peers[2].next())
		require.Equal(t, "1", peers[2].next())
		peers[2].alive()

		// The end of the connection, with its other namespace.
		require.NoError(t, news.Emit(bg, s[1], "last"))
		got, err = c.DisconnectSockets(bg, BroadcastOptions{Rooms: []Room{"three"}}, true)
		require.NoError(t, err)
		require.Equal(t, applied(1), got)
		require.False(t, s[1].Connected())
		require.False(t, elsewhere.Connected())
		require.Equal(t, "/ "+byServer, receive(t, left))
		require.Equal(t, "/b "+byServer, receive(t, bLeft))
		require.Equal(t, `2["news","last"]`, peers[1].next())
		ends := []string{peers[1].next(), peers[1].next()}
		slices.Sort(ends)
		require.Equal(t, []string{"1", "1/b,"}, ends)
		require.Equal(t, "closed", peers[1].next())

		for _, i := range []int{0, 3} {
			require.True(t, s[i].Connected())
			peers[i].alive()
		}
		f.idle()
		left.none(t)
		bLeft.none(t)
	})

	// A handler ends its own socket with the others. The command does not wait for it.
	t.Run("own socket", func(t *testing.T) {
		for _, closeSession := range []bool{false, true} {
			f := start(t, Options{})
			n := f.namespace("/")
			left := f.onDisconnect(n)
			hold := newHold(t)
			results := make(chan CommandResult, 1)
			f.raw(n, func(ctx context.Context, s *Socket, _ RawEvent) error {
				got, err := n.Commands().DisconnectSockets(bg, BroadcastOptions{}, closeSession)
				if err != nil {
					t.Error(err)
				}
				results <- got
				return hold.run(ctx, s)
			})
			p, q := f.dial(nil), f.dial(nil)
			own, other := f.connect(p, "/"), f.connect(q, "/")
			p.send(`2["all"]`)
			require.Equal(t, applied(2), receive(t, results))
			require.False(t, own.Connected())
			require.False(t, other.Connected())
			hold.next()
			require.Equal(t, "/ "+byServer, receive(t, left), "the other socket")
			left.none(t) // the handler still runs
			hold.open()
			require.Equal(t, "/ "+byServer, receive(t, left))
			for _, p := range []*peer{p, q} {
				require.Equal(t, "1", p.next())
				if closeSession {
					require.Equal(t, "closed", p.next())
				} else {
					p.alive()
				}
			}
			f.idle()
			left.none(t)
		}
	})

	// A socket whose client has no CONNECT ack yet: the end is recorded.
	t.Run("pending", func(t *testing.T) {
		for _, closeSession := range []bool{false, true} {
			f := start(t, Options{ConnectTimeout: time.Hour})
			n := f.namespace("/")
			left := f.onDisconnect(n)
			hold := newHold(t)
			f.onConnect(n, hold.run)
			p := f.dial(nil)
			p.send("0")
			s := hold.next()
			c := n.Commands()
			got, err := c.SocketsJoin(bg, BroadcastOptions{Rooms: []Room{s.ID()}}, []Room{"a"})
			require.NoError(t, err)
			require.Equal(t, applied(1), got)
			require.Equal(t, []Room{"a"}, roomsOf(s))
			got, err = c.DisconnectSockets(bg, BroadcastOptions{}, closeSession)
			require.NoError(t, err)
			require.Equal(t, applied(1), got)
			require.True(t, s.Connected())
			require.NoError(t, news.Emit(bg, s, "x"))
			hold.open()
			ackedID(t, "0", p.next())
			require.Equal(t, `2["news","x"]`, p.next())
			require.Equal(t, "1", p.next())
			if closeSession {
				require.Equal(t, "closed", p.next())
			}
			require.Equal(t, "/ "+byServer, receive(t, left))
			f.idle()
			left.none(t)
		}
	})

	// A socket that is gone, also one that ends between the lookup and the lock.
	t.Run("gone", func(t *testing.T) {
		for name, tt := range map[string]struct {
			waits string
			do    func(*Namespace, SocketID) (CommandResult, error)
			local func(LocalCommander, SocketID) error
		}{
			"join": {"(*Socket).updateRooms(", func(n *Namespace, sid SocketID) (CommandResult, error) {
				return n.Commands().SocketsJoin(bg, BroadcastOptions{Rooms: []Room{sid}}, []Room{"a"})
			}, func(l LocalCommander, sid SocketID) error { return l.Join(sid, []Room{"a"}) }},
			"leave": {"(*Socket).updateRooms(", func(n *Namespace, sid SocketID) (CommandResult, error) {
				return n.Commands().SocketsLeave(bg, BroadcastOptions{Rooms: []Room{sid}}, []Room{sid})
			}, func(l LocalCommander, sid SocketID) error { return l.Leave(sid, []Room{sid}) }},
			"disconnect": {"(*Socket).exit(", func(n *Namespace, sid SocketID) (CommandResult, error) {
				return n.Commands().DisconnectSockets(bg, BroadcastOptions{Rooms: []Room{sid}}, true)
			}, func(l LocalCommander, sid SocketID) error { return l.Disconnect(sid, true) }},
		} {
			t.Run(name, func(t *testing.T) {
				f := start(t, Options{})
				n := f.namespace("/")
				p := f.dial(nil)
				s := f.connect(p, "/")
				type outcome struct {
					result CommandResult
					err    error
				}
				done := make(chan outcome, 1)
				unlock := f.lock(&s.mu)
				go func() {
					result, err := tt.do(n, s.ID())
					done <- outcome{result, err}
				}()
				f.waitStack("(*memoryAdapter).command(", tt.waits)
				s.finish(reasonServerDisconnect, s.farewell())
				unlock()
				require.Equal(t, outcome{}, receive(t, done))
				require.Empty(t, roomsOf(s))
				require.Equal(t, "1", p.next())
				p.alive() // DisconnectSockets has not closed a connection for an ended socket

				local := n.LocalSockets().(LocalCommander)
				for _, sid := range []SocketID{s.ID(), "unknown", ""} {
					require.ErrorIs(t, tt.local(local, sid), ErrSocketClosed)
				}
			})
		}
	})

	t.Run("capability", func(t *testing.T) {
		require.Nil(t, (*Namespace)(nil).Commands())
		require.Nil(t, (&Namespace{}).Commands())
		early := false
		f := start(t, Options{Adapter: func(ctx context.Context, n *Namespace) (Adapter, error) {
			early = n.Commands() != nil
			if n.Name() == "/without" {
				return &askedAdapter{}, nil
			}
			return memoryAdapterFactory(ctx, n)
		}})
		require.NotNil(t, f.namespace("/").Commands())
		require.False(t, early)
		require.Nil(t, f.namespace("/without").Commands())
	})

	// Commands, broadcasts and the changes of the sockets themselves at the same time: no
	// deadlock, one OnDisconnect for each socket, and nothing stays behind.
	t.Run("at the same time", func(t *testing.T) {
		const clients, rounds = 4, 25
		f := start(t, Options{OutboundQueueGroups: 1 << 20})
		n := f.namespace("/")
		var ended atomic.Int64
		require.NoError(t, n.OnDisconnect(func(context.Context, *Socket, string) { ended.Add(1) }))
		c := n.Commands()
		stop := make(chan struct{})
		var commands, peers sync.WaitGroup
		for _, do := range []func() error{
			func() error {
				return second(c.SocketsJoin(bg, BroadcastOptions{Except: []Room{"b"}}, []Room{"a", "b"}))
			},
			func() error { return second(c.SocketsLeave(bg, BroadcastOptions{Rooms: []Room{"a"}}, []Room{"b"})) },
			func() error { return second(c.DisconnectSockets(bg, BroadcastOptions{Rooms: []Room{"a"}}, false)) },
			func() error {
				err := second(news.EmitTo(bg, n.To("a", "b"), "x"))
				if errors.Is(err, ErrSocketClosed) {
					return nil
				}
				return err
			},
		} {
			commands.Go(func() {
				for {
					select {
					case <-stop:
						return
					case <-time.After(20 * time.Microsecond):
						if err := do(); err != nil {
							t.Error(err)
						}
					}
				}
			})
		}
		for range clients {
			p := f.dial(nil)
			peers.Go(func() {
				for range rounds {
					p.send("0")
					for { // until the DISCONNECT that a command has caused
						select {
						case pkt, ok := <-p.packets:
							if !ok {
								t.Error("the session ended")
								return
							}
							if pkt.Type != parser.Disconnect {
								continue
							}
						case <-time.After(waitFor):
							t.Error("the socket does not end")
							return
						}
						break
					}
				}
			})
		}
		peers.Wait()
		close(stop)
		commands.Wait()
		f.idle()
		require.EqualValues(t, clients*rounds, ended.Load())
		require.Empty(t, n.sockets)
		a := n.adapter.(*memoryAdapter)
		require.Empty(t, a.sids)
		require.Empty(t, a.rooms)
	})
}

func TestCommandsSendPacket(t *testing.T) {
	f := start(t, Options{MaxEventBytes: 128, MaxAttachments: 1})
	n := f.namespace("/a")
	p, q := f.dial(nil), f.dial(nil)
	s, other := f.connect(p, "/a"), f.connect(q, "/a")
	require.NoError(t, s.Join("room"))
	packet := event(`["x",1,{"a":[2]},{"_placeholder":true,"num":0}]`, []byte("file"))
	packet.Namespace = "/other"
	result, err := n.To("room").SendPacket(bg, packet)
	packet.Data[2], packet.Attachments[0][0] = 'X', 'X' // it has copied them
	require.NoError(t, err)
	require.Equal(t, BroadcastResult{LocalRecipients: 1}, result)
	require.Equal(t, `51-/a,["x",1,{"a":[2]},{"_placeholder":true,"num":0}]+file`, p.next())
	result, err = n.To().Except("room").SendPacket(bg, event(`["y"]`))
	require.NoError(t, err)
	require.Equal(t, BroadcastResult{LocalRecipients: 1}, result)
	require.Equal(t, `2/a,["y"]`, q.next())

	id := uint64(1)
	bad := map[string]struct {
		p    parser.Packet
		want error
	}{
		"an ID":       {parser.Packet{Type: parser.Event, ID: &id, Data: json.RawMessage(`["x"]`)}, parser.ErrInvalid},
		"no EVENT":    {ack(1, `[]`), parser.ErrInvalid},
		"no name":     {event(`[]`), parser.ErrInvalid},
		"no JSON":     {event(`["x"`), parser.ErrInvalid},
		"large":       {event(`["` + strings.Repeat("x", 128) + `"]`), ErrMessageTooLarge},
		"attachments": {event(`["x",{"_placeholder":true,"num":0},{"_placeholder":true,"num":1}]`, nil, nil), ErrTooManyAttachments},
	}
	for name, tt := range bad {
		result, err = n.To().SendPacket(bg, tt.p)
		require.ErrorIs(t, err, tt.want, name)
		require.Zero(t, result, name)
	}
	ctx, cancel := context.WithCancel(bg)
	cancel()
	require.ErrorIs(t, second(n.To().SendPacket(ctx, event(`["x"]`))), context.Canceled)
	require.NoError(t, other.Disconnect())
	require.Equal(t, "1/a,", q.next(), "nothing else was sent")
	p.alive()

	// An adapter that publishes does not see a packet that cannot be sent.
	a := &askedAdapter{}
	g := start(t, Options{MaxEventBytes: 128, MaxAttachments: 1, Adapter: func(context.Context, *Namespace) (Adapter, error) { return a, nil }})
	m := g.namespace("/m")
	for name, tt := range bad {
		result, err = m.To().SendPacket(bg, tt.p)
		require.ErrorIs(t, err, tt.want, name)
		require.Zero(t, result, name)
	}
	require.Zero(t, a.packet)
	result, err = m.To("r").Except("e").Local().SendPacket(bg, event(`["x",1]`))
	require.ErrorIs(t, err, ErrSocketClosed)
	require.Equal(t, BroadcastResult{LocalRecipients: 1, Published: true}, result)
	require.Equal(t, "/m", a.packet.Namespace)
	require.Equal(t, `["x",1]`, string(a.packet.Data))
	require.Equal(t, BroadcastOptions{Rooms: []Room{"r"}, Except: []Room{"e"}, Flags: BroadcastFlags{Local: true}}, a.opts)

	for _, to := range []BroadcastOperator{{}, (*Namespace)(nil).To(), (&Namespace{}).To()} {
		require.ErrorIs(t, second(to.SendPacket(bg, event(`["x"]`))), ErrNamespaceClosed)
	}
}

// flushing starts a Flush and waits until it waits in the queue of the session, or in the
// socket while its CONNECT is pending.
func (f *fixture) flushing(ctx context.Context, s *Socket) <-chan error {
	f.t.Helper()
	before := waitingFlushes(s)
	done := make(chan error, 1)
	go func() { done <- s.Flush(ctx) }()
	require.Eventually(f.t, func() bool { return waitingFlushes(s) > before }, waitFor, time.Millisecond)
	return done
}

func waitingFlushes(s *Socket) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ses.out.mu.Lock()
	defer s.ses.out.mu.Unlock()
	return len(s.flushes) + len(s.ses.out.flushes)
}

func TestCommandsFlush(t *testing.T) {
	// The positions in the queue: a call waits for the groups before it and for no other, and
	// a group that is being written or whose write failed is not written.
	t.Run("queue", func(t *testing.T) {
		is := func(want bool, written chan struct{}) {
			t.Helper()
			select {
			case <-written:
				require.True(t, want, "too early")
			default:
				require.False(t, want, "not told")
			}
		}
		q := newOutbound(10, 10)
		one, two, three, forgotten, late := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
		q.flush(one)
		is(true, one) // nothing is queued
		one = make(chan struct{})
		require.NoError(t, q.push(group{}))
		q.flush(one)
		require.NoError(t, q.push(group{}))
		q.flush(two)
		q.flush(forgotten)
		q.unflush(forgotten)
		require.NoError(t, q.push(group{}))
		q.flush(three)
		taken := q.take(0)
		is(false, one)
		q.done(taken, true)
		is(true, one)
		is(false, two)
		q.done(q.take(pollingBody), true) // both that are left
		is(true, two)
		is(true, three)
		is(false, forgotten)
		require.Empty(t, q.flushes)

		require.NoError(t, q.push(group{}))
		one, two = make(chan struct{}), make(chan struct{})
		q.flush(one)
		q.done(q.take(0), false)
		is(false, one)
		require.NoError(t, q.push(group{}))
		q.flush(two)
		taken = q.take(0)
		q.close()
		require.Empty(t, q.flushes)
		q.flush(late)
		q.done(taken, true)
		q.settle(0, 0, group{})
		is(false, two)
		is(false, late)
	})

	t.Run("websocket", func(t *testing.T) {
		f, g := startGated(t, Options{})
		n := f.namespace("/")
		f.namespace("/b")
		p := f.dial(nil)
		s, b := f.connect(p, "/"), f.connect(p, "/b")
		f.queued(s.ses, 0)
		require.NoError(t, s.Flush(bg), "nothing is queued")
		reopen := g.shut()
		t.Cleanup(reopen)
		for range 3 {
			require.NoError(t, news.Emit(bg, s, "x"))
		}
		f.writing(s.ses, 2)
		done := f.flushing(bg, b) // the messages of the other namespace count
		ctx, cancel := context.WithCancel(bg)
		cancelled := f.flushing(ctx, s)
		cancel()
		require.ErrorIs(t, receive(t, cancelled), context.Canceled)
		require.Equal(t, 1, waitingFlushes(s))
		require.ErrorIs(t, s.Flush(ctx), context.Canceled)
		require.Empty(t, done, "nothing is written")
		reopen()
		require.NoError(t, receive(t, done))
		f.queued(s.ses, 0)
		for range 3 {
			require.Equal(t, `2["news","x"]`, p.next())
		}

		// The end of the socket, and that of the session.
		reopen = g.shut()
		t.Cleanup(reopen)
		require.NoError(t, news.Emit(bg, s, "y"))
		f.writing(s.ses, 0)
		done, bDone := f.flushing(bg, s), f.flushing(bg, b)
		_, err := n.Commands().DisconnectSockets(bg, BroadcastOptions{}, false)
		require.NoError(t, err)
		require.ErrorIs(t, receive(t, done), ErrSocketClosed)
		require.ErrorIs(t, s.Flush(bg), ErrSocketClosed)
		require.Empty(t, bDone)
		s.ses.end(reasonTransportClose)
		require.ErrorIs(t, receive(t, bDone), ErrSocketClosed)
		reopen()
		for _, s := range []*Socket{nil, {}} {
			require.ErrorIs(t, s.Flush(bg), ErrSocketClosed)
		}
	})

	// Written means the response to a poll.
	t.Run("polling", func(t *testing.T) {
		f := start(t, Options{})
		f.namespace("/")
		p, s := f.connectPoller()
		require.NoError(t, news.Emit(bg, s, "x"))
		done := f.flushing(bg, s)
		require.Empty(t, done)
		require.Equal(t, []string{`42["news","x"]`}, p.poll())
		require.NoError(t, receive(t, done))
	})

	t.Run("pending", func(t *testing.T) {
		for _, reject := range []error{nil, errors.New("no")} {
			f := start(t, Options{ConnectTimeout: time.Hour})
			n := f.namespace("/")
			hold := newHold(t)
			f.onConnect(n, hold.run)
			p := f.dial(nil)
			p.send("0")
			s := hold.next()
			f.queued(s.ses, 0) // the queue is empty, and the ack is still to come
			require.NoError(t, news.Emit(bg, s, "x"))
			ctx, cancel := context.WithCancel(bg)
			cancelled := f.flushing(ctx, s)
			cancel()
			require.ErrorIs(t, receive(t, cancelled), context.Canceled)
			require.Zero(t, waitingFlushes(s))
			done := f.flushing(bg, s)
			require.Empty(t, done)
			hold.let(reject)
			if reject != nil {
				require.ErrorIs(t, receive(t, done), ErrSocketClosed)
				require.Equal(t, `4{"message":"no"}`, p.next())
				continue
			}
			require.NoError(t, receive(t, done))
			f.queued(s.ses, 0)
			ackedID(t, "0", p.next())
			require.Equal(t, `2["news","x"]`, p.next())
		}
	})

	// Senders that flush never fill a queue that holds the messages of all of them.
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		const senders, rounds = 4, 50
		f := start(t, Options{OutboundQueueGroups: senders})
		f.namespace("/")
		p := f.dial(tr)
		s := f.connect(p, "/")
		require.NoError(t, s.Flush(bg))
		var wg sync.WaitGroup
		for i := range senders {
			wg.Go(func() {
				for j := range rounds {
					err := news.Emit(bg, s, fmt.Sprint(i, " ", j))
					if err == nil {
						err = s.Flush(bg)
					}
					if err != nil {
						t.Error(err)
						return
					}
				}
			})
		}
		wg.Wait()
		for range senders * rounds {
			require.Contains(t, p.next(), `2["news",`)
		}
		p.alive()
	})
}
