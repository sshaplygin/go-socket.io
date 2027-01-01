package socketio

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

var news = NewEvent[string]("news")

// roomsOf returns the rooms of s but that of its ID, sorted.
func roomsOf(s *Socket) []Room {
	rooms := s.nsp.adapter.SocketRooms(s.id)
	rooms = slices.DeleteFunc(rooms, func(r Room) bool { return r == s.id })
	slices.Sort(rooms)
	return rooms
}

func TestRoomsAndBroadcast(t *testing.T) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		f := start(t, Options{})
		n := f.namespace("/")
		f.namespace("/b")
		var peers [3]*peer
		var s [3]*Socket
		for i := range peers {
			peers[i] = f.dial(tr)
			s[i] = f.connect(peers[i], "/")
		}
		elsewhere := f.connect(peers[0], "/b")
		require.NoError(t, elsewhere.Join("a", "b"))
		require.NoError(t, s[0].Join("a", "b"))
		require.NoError(t, s[1].Join("b"))
		require.NoError(t, s[1].Join())
		require.NoError(t, s[2].Join("c", "gone", "gone too"))
		require.NoError(t, s[2].Leave("gone", "gone too", "never"))
		require.NoError(t, s[2].Leave())
		require.Equal(t, []Room{"c"}, roomsOf(s[2]))
		for i, tt := range []struct {
			to   BroadcastOperator
			want []int
		}{
			{n.To(), []int{0, 1, 2}},
			{n.To("a"), []int{0}},
			{n.To("a", "b"), []int{0, 1}},
			{n.To("a", "c", "a"), []int{0, 2}},
			{n.To("gone", "none"), nil},
			{n.To("b").Except("a"), []int{1}},
			{n.To().Except("a").Except("c"), []int{1}},
			{n.To(s[1].ID()), []int{1}},
			{n.To().Except(s[1].ID()).Local(), []int{0, 2}},
			{n.To("b", s[2].ID()).Except(s[0].ID()), []int{1, 2}},
		} {
			result, err := news.EmitTo(bg, tt.to, fmt.Sprint(i))
			require.NoError(t, err)
			require.Equal(t, BroadcastResult{LocalRecipients: len(tt.want)}, result, i)
			for _, w := range tt.want {
				require.Equal(t, fmt.Sprintf(`2["news","%d"]`, i), peers[w].next())
			}
		}
		_, err := NewEvent[Args2[Binary, message]]("binary").EmitTo(bg, n.To("a"), Args2[Binary, message]{Binary("1"), message{File: Binary("2")}})
		require.NoError(t, err)
		require.Equal(t, `52-["binary",{"_placeholder":true,"num":0},{"File":{"_placeholder":true,"num":1},"Text":""}]+1+2`, peers[0].next())
		require.Equal(t, []Room{"a", "b"}, roomsOf(elsewhere))

		// The room of the ID can be left, as in Node.
		require.NoError(t, s[1].Leave(s[1].ID()))
		result, err := news.EmitTo(bg, n.To(s[1].ID()), "x")
		require.NoError(t, err)
		require.Zero(t, result)

		// A socket that has ended is in no room.
		require.NoError(t, s[0].Disconnect())
		require.ErrorIs(t, s[0].Join("a"), ErrSocketClosed)
		require.NoError(t, s[0].Leave("a"))
		result, err = news.EmitTo(bg, n.To("a", "b"), "last")
		require.NoError(t, err)
		require.Equal(t, 1, result.LocalRecipients)
		require.Equal(t, `2["news","last"]`, peers[1].next())
		require.Equal(t, "1", peers[0].next())
		for _, p := range peers {
			p.alive()
		}
		for _, line := range f.log.all() {
			require.Contains(t, line, "/none")
		}
	})

	// Emit and EmitTo have copied the payload when they return.
	t.Run("payload changed after the call", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		p := f.poller() // nothing is written before it polls
		s := f.join(p)
		v := Args2[Binary, map[string][]int]{Binary("file"), map[string][]int{"a": {1}}}
		args := event(`["raw",{"_placeholder":true,"num":0}]`, []byte("file"))
		e := NewEvent[Args2[Binary, map[string][]int]]("e")
		require.NoError(t, e.Emit(bg, s, v))
		_, err := e.EmitTo(bg, n.To(), v)
		require.NoError(t, err)
		require.NoError(t, s.SendPacket(bg, args))
		v.First[0], v.Second["a"][0] = 'X', 7
		args.Data[2], args.Attachments[0][0] = 'X', 'X'
		one := []string{`451-["e",{"_placeholder":true,"num":0},{"a":[1]}]`, "bZmlsZQ=="}
		require.Equal(t, append(append(slices.Clone(one), one...), `451-["raw",{"_placeholder":true,"num":0}]`, "bZmlsZQ=="), p.poll())
	})

	// The error of a payload is one error and nobody gets the event. That of a recipient
	// names it and the others get the event.
	t.Run("errors", func(t *testing.T) {
		f, g := startGated(t, Options{MaxEventBytes: 64, OutboundQueueGroups: 1})
		n := f.namespace("/")
		slow, ok := f.dial(nil), f.dial(nil)
		s, other := f.connect(slow, "/"), f.connect(ok, "/")
		for name, err := range map[string]error{
			"large":     second(news.EmitTo(bg, n.To(), strings.Repeat("x", 64))),
			"broadcast": second(n.adapter.Broadcast(bg, event(`["`+strings.Repeat("x", 64)+`"]`), BroadcastOptions{})),
		} {
			require.ErrorIs(t, err, ErrMessageTooLarge, name)
			require.NotContains(t, err.Error(), "recipients", name)
		}
		require.Error(t, second(NewEvent[chan int]("e").EmitTo(bg, n.To(), nil)))
		require.ErrorIs(t, second(n.adapter.Broadcast(bg, ack(1, `[]`), BroadcastOptions{})), parser.ErrInvalid)
		ctx, cancel := context.WithCancel(bg)
		cancel()
		result, err := news.EmitTo(ctx, n.To(), "x")
		require.ErrorIs(t, err, context.Canceled)
		require.Zero(t, result)

		reopen := g.shut()
		f.queued(s.ses, 0)
		require.NoError(t, news.Emit(bg, s, "written"))
		f.writing(s.ses, 0) // it takes no place in the queue any more: one message more fits
		require.NoError(t, news.Emit(bg, s, "fills"))
		f.queued(other.ses, 0)
		result, err = news.EmitTo(bg, n.To(), "y")
		reopen()
		require.ErrorIs(t, err, ErrWriteBufferFull)
		require.Equal(t, 1, result.LocalRecipients)
		require.Equal(t, `2["news","y"]`, ok.next())
		f.endedFor(s, "write buffer full")
		result, err = news.EmitTo(bg, n.To(), "z")
		require.NoError(t, err)
		require.Equal(t, 1, result.LocalRecipients)
		require.Equal(t, `2["news","z"]`, ok.next())
	})

	t.Run("LocalSockets", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		p := f.dial(nil)
		s := f.connect(p, "/")
		local := n.LocalSockets()
		require.NoError(t, local.Deliver(bg, s.ID(), event(`["x"]`)))
		require.Equal(t, `2["x"]`, p.next())
		require.ErrorIs(t, local.Deliver(bg, s.ID(), ack(1, `[]`)), parser.ErrInvalid)
		require.ErrorIs(t, local.Deliver(bg, "unknown", event(`["x"]`)), ErrSocketClosed)
		require.NoError(t, s.Join("a"))
		got, ok := local.Snapshot(s.ID())
		require.True(t, ok)
		slices.Sort(got.Rooms)
		want := []Room{"a", s.ID()}
		slices.Sort(want)
		require.NotEmpty(t, got.Handshake)
		require.Equal(t, RemoteSocket{ID: s.ID(), Rooms: want, Handshake: got.Handshake}, got)
		ids, err := n.adapter.Sockets(bg, []Room{"a"})
		require.NoError(t, err)
		require.Equal(t, []SocketID{s.ID()}, ids)
		require.NoError(t, s.Disconnect())
		_, ok = local.Snapshot(s.ID())
		require.False(t, ok)
		require.ErrorIs(t, local.Deliver(bg, s.ID(), event(`["x"]`)), ErrSocketClosed)
		require.Empty(t, n.sockets)
		_, ok = localSockets{n}.Snapshot("unknown")
		require.False(t, ok)
	})

	// The adapter of the namespace gets the selection and the packet once.
	t.Run("adapter", func(t *testing.T) {
		a := &askedAdapter{}
		f := start(t, Options{Adapter: func(context.Context, *Namespace) (Adapter, error) { return a, nil }})
		n := f.namespace("/a")
		to := n.To("a", "b").Except("c")
		result, err := news.EmitTo(bg, to.Local(), "x")
		require.ErrorIs(t, err, ErrSocketClosed)
		require.Equal(t, BroadcastResult{LocalRecipients: 1, Published: true}, result)
		require.Equal(t, "/a", a.packet.Namespace)
		require.Equal(t, `["news","x"]`, string(a.packet.Data))
		require.Equal(t, BroadcastOptions{Rooms: []Room{"a", "b"}, Except: []Room{"c"}, Flags: BroadcastFlags{Local: true}}, a.opts)
		_, _ = news.EmitTo(bg, to, "x")
		require.False(t, a.opts.Flags.Local)
	})

	t.Run("not ready", func(t *testing.T) {
		var early, failed *Namespace
		var in error
		fail := errors.New("no broker")
		f := start(t, Options{Adapter: func(ctx context.Context, n *Namespace) (Adapter, error) {
			_, in = news.EmitTo(ctx, n.To("a"), "x")
			early = n
			if n.Name() == "/failed" {
				failed = n
				return nil, fail
			}
			return memoryAdapterFactory(ctx, n)
		}})
		_, err := f.srv.Namespace(bg, "/failed")
		require.ErrorIs(t, err, fail)
		require.ErrorIs(t, in, errNotRegistered)
		require.ErrorIs(t, second(news.EmitTo(bg, failed.To(), "x")), errNotRegistered)
		in = nil
		f.namespace("/")
		require.ErrorIs(t, in, errNotRegistered)
		require.NoError(t, second(news.EmitTo(bg, early.To(), "x")), "it is registered now")
		for _, n := range []*Namespace{nil, {}} {
			require.ErrorIs(t, second(news.EmitTo(bg, n.To(), "x")), ErrNamespaceClosed)
		}
		require.ErrorIs(t, second(news.EmitTo(bg, BroadcastOperator{}, "x")), ErrNamespaceClosed)
	})

	// The room changes, the broadcasts, the queries of the adapter and the ends of the sockets
	// at the same time: no deadlock, and nothing of a socket that has ended stays behind.
	t.Run("at the same time", func(t *testing.T) {
		f := start(t, Options{OutboundQueueGroups: 1 << 20})
		n := f.namespace("/")
		rooms := []Room{"a", "b", "c"}
		var connected sync.Map // the sockets of each client, by session ID
		f.onConnect(n, func(_ context.Context, s *Socket) error {
			sockets, _ := connected.Load(s.ses.conn.ID())
			sockets.(chan *Socket) <- s
			return s.Join(rooms...)
		})
		var wg sync.WaitGroup
		stop := make(chan struct{})
		busy := func(work func()) {
			wg.Go(func() {
				for {
					select {
					case <-stop:
						return
					case <-time.After(20 * time.Microsecond):
						work()
					}
				}
			})
		}
		for range 2 {
			busy(func() {
				if _, err := news.EmitTo(bg, n.To(rooms[rand.N(3)]).Except(rooms[rand.N(3)]), "x"); err != nil && !errors.Is(err, ErrSocketClosed) {
					t.Errorf("broadcast: %v", err)
				}
			})
		}
		busy(func() {
			_, _ = n.adapter.FetchSockets(bg, BroadcastOptions{Rooms: rooms})
			_, _ = n.adapter.Sockets(bg, nil)
		})
		var ended sync.Map
		var clients sync.WaitGroup
		for range 4 {
			p, sockets := f.dial(nil), make(chan *Socket, 1)
			connected.Store(p.conn.ID(), sockets)
			go func() {
				for range p.packets { // until the connection ends
				}
			}()
			clients.Go(func() {
				for range 30 {
					p.send("0")
					s := <-sockets
					for i := range 20 {
						if i%2 == 0 {
							_ = s.Leave(rooms[rand.N(3)], rooms[rand.N(3)])
						} else {
							_ = s.Join(rooms[rand.N(3)], rooms[rand.N(3)])
						}
					}
					p.send("1")
					select {
					case <-s.Context().Done():
					case <-time.After(waitFor):
						t.Error("the socket does not end")
						return
					}
					ended.Store(s.ID(), s)
				}
			})
		}
		clients.Wait()
		close(stop)
		wg.Wait()
		f.idle()
		require.Empty(t, n.sockets)
		a := n.adapter.(*memoryAdapter)
		require.Empty(t, a.sids)
		require.Empty(t, a.rooms)
		ended.Range(func(_, s any) bool {
			require.ErrorIs(t, s.(*Socket).Join("a"), ErrSocketClosed)
			return true
		})
		require.Empty(t, a.sids)
	})

	// The end of a socket and a Join: the Join comes first and is undone, or returns the error.
	t.Run("Join during the end", func(t *testing.T) {
		a := &watchedAdapter{}
		reached, resume := make(chan struct{}, 1), make(chan struct{})
		a.delAll = func() { reached <- struct{}{}; <-resume }
		f := start(t, Options{Adapter: a.factory})
		n := f.namespace("/")
		p := f.dial(nil)
		s := f.connect(p, "/")
		require.NoError(t, s.Join("before"))
		done := make(chan error, 2)
		go func() { done <- s.Disconnect() }()
		receive(t, reached) // the end holds the lock of the socket
		joined := make(chan error, 1)
		go func() { joined <- s.Join("during") }()
		present, delivered := make(chan bool, 1), make(chan error, 1)
		go func() { _, ok := n.LocalSockets().Snapshot(s.ID()); present <- ok }()
		go func() { delivered <- second(news.EmitTo(bg, n.To("before"), "x")) }()
		f.waitStack("(*Socket).Join(")
		f.waitStack("localSockets.Snapshot(")
		f.waitStack("(*Socket).submit(")
		resume <- struct{}{}
		require.NoError(t, receive(t, done))
		require.ErrorIs(t, receive(t, joined), ErrSocketClosed)
		require.False(t, receive(t, present))
		require.ErrorIs(t, receive(t, delivered), ErrSocketClosed)
		require.Nil(t, n.adapter.SocketRooms(s.ID()))
		close(resume)
	})

	// In OnDisconnect the socket is gone for everybody.
	t.Run("in OnDisconnect", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		result := make(chan error, 1)
		require.NoError(t, n.OnDisconnect(func(ctx context.Context, s *Socket, _ string) {
			sent, err := news.EmitTo(ctx, n.To("a", s.ID()), "left")
			switch {
			case !errors.Is(s.Join("a"), ErrSocketClosed) || s.Leave("a") != nil:
				err = errors.New("Join or Leave")
			case sent.LocalRecipients != 1:
				err = fmt.Errorf("%d recipients", sent.LocalRecipients)
			}
			result <- err
		}))
		p, other := f.dial(nil), f.dial(nil)
		require.NoError(t, f.connect(p, "/").Join("a"))
		require.NoError(t, f.connect(other, "/").Join("a"))
		p.send("1")
		require.NoError(t, receive(t, result))
		require.Equal(t, `2["news","left"]`, other.next())
	})
}

// askedAdapter keeps the last broadcast and gives it a result.
type askedAdapter struct {
	Adapter
	packet parser.Packet
	opts   BroadcastOptions
}

func (a *askedAdapter) Broadcast(_ context.Context, p parser.Packet, opts BroadcastOptions) (BroadcastResult, error) {
	a.packet, a.opts = p, opts
	return BroadcastResult{LocalRecipients: 1, Published: true}, ErrSocketClosed
}

func (a *askedAdapter) Close() error { return nil }

func second[T any](_ T, err error) error { return err }

// TestEmitToLimits: an event that cannot be sent goes to nobody, also when each of its arguments
// could be sent and when the adapter does not check it before it publishes it.
func TestEmitToLimits(t *testing.T) {
	asked := &askedAdapter{}
	for name, adapter := range map[string]AdapterFactory{
		"memory adapter": nil,
		"other adapter":  func(context.Context, *Namespace) (Adapter, error) { return asked, nil },
	} {
		t.Run(name, func(t *testing.T) {
			f := start(t, Options{MaxEventBytes: 256, MaxAttachments: 1, Adapter: adapter})
			to := f.namespace("/a").To()
			long, file := strings.Repeat("x", 200), Binary("file")
			nested := any(1)
			for range parser.DefaultMaxDepth { // with the array of the event one level too deep
				nested = []any{nested}
			}
			for name, tt := range map[string]struct {
				emit func() (BroadcastResult, error)
				want error
			}{
				"argument": {func() (BroadcastResult, error) { return news.EmitTo(bg, to, long+long) }, ErrMessageTooLarge},
				"envelope": {func() (BroadcastResult, error) { return news.EmitTo(bg, to, strings.Repeat("x", 248)) }, ErrMessageTooLarge},
				"arguments": {func() (BroadcastResult, error) {
					return NewEvent[Args2[string, string]]("x").EmitTo(bg, to, Args2[string, string]{long, long})
				}, ErrMessageTooLarge},
				"attachments": {func() (BroadcastResult, error) {
					return NewEvent[Args2[Binary, Binary]]("x").EmitTo(bg, to, Args2[Binary, Binary]{file, file})
				}, ErrTooManyAttachments},
				"depth":         {func() (BroadcastResult, error) { return NewEvent[any]("x").EmitTo(bg, to, nested) }, parser.ErrDepth},
				"reserved name": {func() (BroadcastResult, error) { return NewEvent[string]("connect").EmitTo(bg, to, "x") }, parser.ErrInvalid},
			} {
				result, err := tt.emit()
				require.ErrorIs(t, err, tt.want, name)
				require.Zero(t, result, name)
				require.Zero(t, asked.packet, name)
			}
		})
	}
}

func TestJoinInMiddleware(t *testing.T) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		f := start(t, Options{})
		n := f.namespace("/")
		var reject error
		leave := false
		inRoom := func(when string, want int) {
			t.Helper()
			result, err := news.EmitTo(bg, n.To("early", "later"), when)
			require.NoError(t, err)
			require.Equal(t, want, result.LocalRecipients, when)
		}
		sockets := make(chan *Socket, 1)
		second := newHold(t)
		f.use(n,
			func(_ context.Context, s *Socket, _ json.RawMessage) error {
				return errors.Join(s.Join("early", "left"), s.Join("later"), s.Leave("left", "never", s.ID()))
			},
			second.middleware,
			func(_ context.Context, s *Socket, _ json.RawMessage) error {
				if leave {
					return s.Disconnect()
				}
				return reject
			},
		)
		onConnect := newHold(t)
		f.onConnect(n, func(ctx context.Context, s *Socket) error { sockets <- s; return onConnect.run(ctx, s) })
		p := f.dial(tr)

		// Applied when every middleware has passed, before OnConnect runs.
		p.send("0")
		s := second.next()
		require.Nil(t, n.adapter.SocketRooms(s.ID()))
		require.Nil(t, n.socket(s.ID()))
		_, ok := n.LocalSockets().Snapshot(s.ID())
		require.False(t, ok)
		require.ErrorIs(t, n.LocalSockets().Deliver(bg, s.ID(), event(`["x"]`)), ErrSocketClosed)
		inRoom("in the middleware", 0)
		second.let(nil)
		onConnect.next()
		require.Same(t, s, receive(t, sockets))
		require.Equal(t, []Room{"early", "later"}, roomsOf(s))
		require.Contains(t, n.adapter.SocketRooms(s.ID()), s.ID())
		inRoom("in OnConnect", 1)
		onConnect.let(nil)
		require.Equal(t, s.ID(), ackedID(t, "0", p.next()))
		require.Equal(t, `2["news","in OnConnect"]`, p.next())
		p.send("1")
		receive(t, s.Context().Done())

		// Forgotten when a later middleware rejects.
		reject = errors.New("rejected")
		p.send("0")
		s = second.next()
		second.let(nil)
		require.Equal(t, `4{"message":"rejected"}`, p.next())
		require.Nil(t, n.adapter.SocketRooms(s.ID()))
		require.ErrorIs(t, s.Join("early"), ErrSocketClosed)
		inRoom("after the rejection", 0)
		require.Empty(t, n.adapter.(*memoryAdapter).rooms)
		require.Nil(t, s.early)

		// Forgotten when a later middleware calls Disconnect.
		leave = true
		p.send("0")
		s = second.next()
		second.let(nil)
		receive(t, s.Context().Done())
		inRoom("after Disconnect", 0)
		require.Empty(t, n.adapter.(*memoryAdapter).rooms)
	})
}

// TestHeldBroadcasts: what others send to a socket whose CONNECT is pending waits behind the
// CONNECT ack, or is discarded with the rejection.
func TestHeldBroadcasts(t *testing.T) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		f := start(t, Options{})
		n := f.namespace("/")
		h := newHold(t)
		var events atomic.Int32
		f.raw(n, func(context.Context, *Socket, RawEvent) error { events.Add(1); return nil })
		f.onConnect(n, func(ctx context.Context, s *Socket) error { return errors.Join(s.Join("room"), h.run(ctx, s)) })
		p := f.dial(tr)
		for _, reject := range []error{nil, errors.New("rejected")} {
			p.send("0")
			s := h.next()
			require.NoError(t, news.Emit(bg, s, "0"))
			result, err := news.EmitTo(bg, n.To("room"), "1")
			require.NoError(t, err)
			require.Equal(t, 1, result.LocalRecipients)
			require.NoError(t, n.LocalSockets().Deliver(bg, s.ID(), event(`["news","2"]`)))
			asked := request(bg, s, "3")
			require.Eventually(t, func() bool { return len(pending(s)) == 1 }, waitFor, time.Millisecond)
			id := pending(s)[0]
			require.NoError(t, second(news.EmitTo(bg, n.To(s.ID()), "4")))

			// The client does not know that it will be connected, nor the request: what it
			// sends now is dropped.
			before := len(f.log.all())
			p.send(`2["early"]`)
			p.send(fmt.Sprintf(`3%d[null,"guessed"]`, id))
			p.alive()
			require.Equal(t, []uint64{id}, pending(s))
			require.Equal(t, []string{
				"DEBUG socketio: packet dropped nsp=/ type=EVENT",
				"DEBUG socketio: packet dropped nsp=/ type=ACK",
			}, f.log.all()[before:before+2])
			h.let(reject)
			if reject == nil {
				require.Equal(t, s.ID(), ackedID(t, "0", p.next()))
				for i := range 3 {
					require.Equal(t, fmt.Sprintf(`2["news","%d"]`, i), p.next())
				}
				require.Equal(t, fmt.Sprintf(`2%d["ask","3"]`, id), p.next())
				require.Equal(t, `2["news","4"]`, p.next())
				p.send(fmt.Sprintf(`3%d[null,"yes"]`, id))
				require.Equal(t, answer{value: "yes"}, receive(t, asked))
				p.send("1")
				receive(t, s.Context().Done())
				continue
			}
			require.Equal(t, `4{"message":"rejected"}`, p.next())
			require.ErrorIs(t, receive(t, asked).err, ErrSocketClosed)
			result, err = news.EmitTo(bg, n.To("room"), "late")
			require.NoError(t, err)
			require.Zero(t, result)
			p.alive()
			f.quiet(s.ses, s)
			f.settled(s.ses)
		}
		require.Zero(t, events.Load())
	})

	// A request in OnConnect lasts until the deadline, which rejects the client. On a slow
	// machine the deadline can come before OnConnect starts; the next attempt has more time.
	t.Run("RequestAck in OnConnect", func(t *testing.T) {
		var ended chan error
		for timeout := 20 * time.Millisecond; len(ended) == 0; timeout *= 2 {
			require.Less(t, timeout, 2*waitFor, "OnConnect never started")
			f := start(t, Options{ConnectTimeout: timeout})
			ended = make(chan error, 1)
			f.onConnect(f.namespace("/"), func(ctx context.Context, s *Socket) error {
				_, err := ask.EmitWithAck(ctx, s, "x")
				ended <- err
				return err
			})
			p := f.dial(nil)
			p.send("0")
			require.Equal(t, "4"+deadlineError, p.next(), "the request ended before the deadline")
			f.idle()
		}
		err := <-ended
		require.True(t, errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrSocketClosed), err)
	})

	// Broadcasts during many CONNECTs: each client gets the CONNECT ack first, and then
	// every broadcast that counted it, in order.
	t.Run("race", func(t *testing.T) {
		f := start(t, Options{OutboundQueueGroups: 1 << 20, Engine: engineio.Options{PingInterval: time.Hour}})
		n := f.namespace("/")
		counted := 0
		stop, done := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(done)
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				result, err := news.EmitTo(bg, n.To(), fmt.Sprint(i))
				if err != nil && !errors.Is(err, ErrSocketClosed) {
					t.Errorf("broadcast: %v", err)
				}
				counted += result.LocalRecipients
				time.Sleep(50 * time.Microsecond)
			}
		}()
		p := f.dial(nil)
		got := 0
		for range 100 {
			p.send("0")
			ackedID(t, "0", p.next())
			p.send("1")
			p.send("0/none,")
			last := -1
			for {
				text := p.next()
				if strings.HasPrefix(text, "4/none,") {
					break
				}
				var i int
				_, err := fmt.Sscanf(text, `2["news","%d"]`, &i)
				require.NoError(t, err, text)
				if last >= 0 {
					require.Equal(t, last+1, i)
				}
				last = i
				got++
			}
		}
		close(stop)
		<-done
		require.Equal(t, counted, got)
	})
}
