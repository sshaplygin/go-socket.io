package socketio

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
)

// noRooms is an adapter whose sockets are in no room.
type noRooms struct{ *memoryAdapter }

func (noRooms) SocketRooms(SocketID) []Room { return nil }

// found returns what Sockets finds, sorted.
func (n *Namespace) found(t testing.TB, rooms ...Room) []SocketID {
	t.Helper()
	ids, err := n.Sockets(bg, rooms...)
	require.NoError(t, err)
	slices.Sort(ids)
	return ids
}

func idsOf(sockets ...*Socket) []SocketID {
	ids := make([]SocketID, len(sockets))
	for i, s := range sockets {
		ids[i] = s.ID()
	}
	slices.Sort(ids)
	return ids
}

func (n *Namespace) count(t testing.TB, room Room) int {
	t.Helper()
	count, err := n.RoomLen(bg, room)
	require.NoError(t, err)
	return count
}

func TestRooms(t *testing.T) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		f := start(t, Options{})
		n := f.namespace("/")
		elsewhere := f.namespace("/b")
		require.Empty(t, n.found(t))
		var peers [3]*peer
		var s [3]*Socket
		for i := range peers {
			peers[i] = f.dial(tr)
			s[i] = f.connect(peers[i], "/")
		}
		require.NoError(t, f.connect(peers[0], "/b").Join("a", "only b"))
		require.NoError(t, s[0].Join("a", "b"))
		require.NoError(t, s[1].Join("b", "c"))

		for room, want := range map[Room]int{"a": 1, "b": 2, "c": 1, "none": 0, "only b": 0, "": 0, s[2].ID(): 1} {
			require.Equal(t, want, n.count(t, room), room)
		}
		require.Equal(t, 1, elsewhere.count(t, "a"))
		require.Equal(t, idsOf(s[:]...), n.found(t))
		require.Equal(t, idsOf(s[0], s[1]), n.found(t, "a", "b", "c"))
		require.Equal(t, idsOf(s[1], s[2]), n.found(t, "c", s[2].ID(), "none"))
		require.Empty(t, n.found(t, "none"))

		rooms := s[0].Rooms()
		require.ElementsMatch(t, []Room{s[0].ID(), "a", "b"}, rooms)
		clear(rooms)
		require.ElementsMatch(t, []Room{s[0].ID(), "a", "b"}, s[0].Rooms(), "the caller owns the result")
		require.Equal(t, []Room{s[2].ID()}, s[2].Rooms())

		// To leaves the sender out, also when a room of the selection is its own.
		for i, tt := range []struct {
			to   BroadcastOperator
			want []int
		}{
			{s[0].To(), []int{1, 2}},
			{s[0].To("a"), nil},
			{s[0].To("b"), []int{1}},
			{s[0].To("a", "b", s[2].ID()), []int{1, 2}},
			{s[0].To(s[0].ID()), nil},
			{s[2].To("b"), []int{0, 1}},
			{s[2].To("b").Except("c").Local(), []int{0}},
		} {
			result, err := news.EmitTo(bg, tt.to, fmt.Sprint(i))
			require.NoError(t, err)
			require.Equal(t, len(tt.want), result.LocalRecipients, i)
			for _, w := range tt.want {
				require.Equal(t, fmt.Sprintf(`2["news","%d"]`, i), peers[w].next())
			}
		}

		require.NoError(t, s[1].LeaveAll())
		require.Equal(t, []Room{s[1].ID()}, s[1].Rooms())
		require.NoError(t, s[1].LeaveAll())
		require.Equal(t, 1, n.count(t, "b"))
		require.Equal(t, 0, n.count(t, "c"))
		require.Equal(t, idsOf(s[:]...), n.found(t))
		require.NoError(t, s[1].Join("b"))
		require.Equal(t, 2, n.count(t, "b"))

		// The room of the ID stays left when the application has left it.
		require.NoError(t, s[1].Leave(s[1].ID()))
		require.NoError(t, s[1].LeaveAll())
		require.Empty(t, s[1].Rooms())

		// After the end.
		require.NoError(t, s[0].Disconnect())
		require.Empty(t, s[0].Rooms())
		require.NoError(t, s[0].LeaveAll())
		require.Equal(t, idsOf(s[1], s[2]), n.found(t))
		require.Equal(t, 0, n.count(t, "a"))
		result, err := news.EmitTo(bg, s[0].To(), "left")
		require.NoError(t, err)
		require.Equal(t, 2, result.LocalRecipients)
		require.Equal(t, "1", peers[0].next())
	})

	// The socket is counted from the end of its middleware to its own end.
	t.Run("callbacks", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		middleware, onConnect := newHold(t), newHold(t)
		f.use(n, func(ctx context.Context, s *Socket, _ json.RawMessage) error {
			return errors.Join(s.Join("forgotten", s.ID()), s.LeaveAll(), s.Join("a"), middleware.run(ctx, s))
		})
		f.onConnect(n, func(ctx context.Context, s *Socket) error { return errors.Join(s.Join("b"), onConnect.run(ctx, s)) })
		type seen struct {
			rooms  []Room
			counts [2]int
			err    error
		}
		ended := make(chan seen, 1)
		require.NoError(t, n.OnDisconnect(func(ctx context.Context, s *Socket, _ string) {
			got := seen{rooms: s.Rooms(), err: s.LeaveAll()}
			var errs [2]error
			got.counts[0], errs[0] = n.RoomLen(ctx, "a")
			all, err := n.Sockets(ctx)
			got.counts[1], errs[1] = len(all), err
			got.err = errors.Join(got.err, errs[0], errs[1])
			ended <- got
		}))
		p := f.dial(nil)
		p.send("0")
		s := middleware.next()
		require.Empty(t, s.Rooms())
		require.Equal(t, 0, n.count(t, "a"))
		require.Empty(t, n.found(t))
		middleware.let(nil)
		onConnect.next()
		require.ElementsMatch(t, []Room{s.ID(), "a", "b"}, s.Rooms())
		require.Equal(t, 1, n.count(t, "a"))
		require.Equal(t, 1, n.count(t, "b"))
		require.Equal(t, 0, n.count(t, "forgotten"))
		require.Equal(t, idsOf(s), n.found(t))
		onConnect.let(nil)
		require.Equal(t, s.ID(), ackedID(t, "0", p.next()))
		p.send("1")
		require.Equal(t, seen{}, receive(t, ended))
	})

	// The adapter of the namespace answers, with the part it has and its error.
	t.Run("adapter", func(t *testing.T) {
		a := &clusterAdapter{ids: []SocketID{"x", "y"}, err: context.DeadlineExceeded}
		f := start(t, Options{Adapter: func(context.Context, *Namespace) (Adapter, error) { return a, nil }})
		n := f.namespace("/a")
		count, err := n.RoomLen(bg, "a")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, 2, count)
		require.Equal(t, []Room{"a"}, a.rooms)
		ids, err := n.Sockets(bg, "a", "b")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, a.ids, ids)
		require.Equal(t, []Room{"a", "b"}, a.rooms)
		_, _ = n.Sockets(bg)
		require.Empty(t, a.rooms)
	})

	t.Run("not ready", func(t *testing.T) {
		var in error
		f := start(t, Options{Adapter: func(ctx context.Context, n *Namespace) (Adapter, error) {
			_, err := n.RoomLen(ctx, "a")
			in = errors.Join(err, second(n.Sockets(ctx)))
			return memoryAdapterFactory(ctx, n)
		}})
		require.Zero(t, f.namespace("/").count(t, "a"))
		require.ErrorIs(t, in, errNotRegistered)
		for _, n := range []*Namespace{nil, {}} {
			require.ErrorIs(t, second(n.RoomLen(bg, "a")), ErrNamespaceClosed)
			require.ErrorIs(t, second(n.Sockets(bg)), ErrNamespaceClosed)
		}
		for _, s := range []*Socket{nil, {}} {
			require.Nil(t, s.Rooms())
			require.NoError(t, s.LeaveAll())
			require.ErrorIs(t, second(news.EmitTo(bg, s.To("a"), "x")), ErrNamespaceClosed)
		}
	})
}

// removingAdapter is a memory adapter that records the rooms that DelAll removes a socket from.
type removingAdapter struct {
	*memoryAdapter
	removed *sync.Map // SocketID to []Room
}

func (a removingAdapter) DelAll(sid SocketID) {
	a.removed.Store(sid, a.SocketRooms(sid))
	a.memoryAdapter.DelAll(sid)
}

func TestLastRooms(t *testing.T) {
	// OnDisconnect has the rooms, whatever ends the socket, and tells their members who left.
	t.Run("reasons", func(t *testing.T) {
		overWebsocket := func(f *fixture) (*peer, *Socket) {
			p := f.dial(nil)
			return p, f.connect(p, "/")
		}
		// Each case connects a socket and returns it with what ends it.
		tests := map[string]struct {
			opts   Options
			client func(f *fixture, h *hold) (s *Socket, end func())
		}{
			reasonClientDisconnect: {Options{}, func(f *fixture, _ *hold) (*Socket, func()) {
				p, s := overWebsocket(f)
				return s, func() { p.send("1") }
			}},
			reasonServerDisconnect: {Options{}, func(f *fixture, _ *hold) (*Socket, func()) {
				_, s := overWebsocket(f)
				return s, func() { _ = s.Disconnect() }
			}},
			reasonTransportClose: {Options{}, func(f *fixture, _ *hold) (*Socket, func()) {
				p, s := overWebsocket(f)
				return s, func() { _ = p.conn.Close() }
			}},
			reasonTransportError: {Options{}, func(f *fixture, _ *hold) (*Socket, func()) {
				p, s := f.connectPoller()
				return s, func() { p.post("2") } // a client sends no PING
			}},
			DisconnectReasonPingTimeout: {Options{Engine: engineio.Options{PingInterval: time.Second, PingTimeout: time.Second}},
				func(f *fixture, _ *hold) (*Socket, func()) {
					_, s := f.connectPoller()
					return s, func() {} // it gets no PONG
				}},
			reasonParseError: {Options{}, func(f *fixture, _ *hold) (*Socket, func()) {
				p, s := overWebsocket(f)
				return s, func() { p.send("0") }
			}},
			reasonWriteBufferFull: {Options{OutboundQueueBytes: 16 << 10}, func(f *fixture, _ *hold) (*Socket, func()) {
				_, s := overWebsocket(f)
				return s, func() {
					require.ErrorIs(f.t, s.SendPacket(bg, event(`["`+strings.Repeat("x", 16<<10)+`"]`)), ErrWriteBufferFull)
				}
			}},
			reasonHandlerQueueFull: {Options{HandlerQueueEvents: 1}, func(f *fixture, h *hold) (*Socket, func()) {
				p, s := overWebsocket(f)
				return s, func() {
					p.send(`2["hold"]`)
					h.next()
					p.send(`2["hold"]`)
					p.send(`2["hold"]`)
					receive(f.t, s.Context().Done())
					h.open()
				}
			}},
			reasonShutdown: {Options{}, func(f *fixture, _ *hold) (*Socket, func()) {
				_, s := overWebsocket(f)
				return s, func() { require.NoError(f.t, f.srv.Shutdown(bg)) }
			}},
		}
		for reason, tt := range tests {
			t.Run(reason, func(t *testing.T) {
				f := start(t, tt.opts)
				n := f.namespace("/")
				h := newHold(t)
				f.raw(n, func(ctx context.Context, s *Socket, _ RawEvent) error { return h.run(ctx, s) })
				type end struct {
					reason      string
					rooms, last []Room
					told        BroadcastResult
					err         error
				}
				ended := make(chan end, 4)
				require.NoError(t, n.OnDisconnect(func(ctx context.Context, s *Socket, reason string) {
					got := end{reason: reason, rooms: s.Rooms(), last: s.LastRooms()}
					got.told, got.err = news.EmitTo(ctx, n.To(got.last...), string(s.ID()))
					ended <- got
				}))
				s, finish := tt.client(f, h)
				require.NoError(t, s.Join("a", "b", "gone"))
				require.NoError(t, s.Leave("gone"))
				require.Nil(t, s.LastRooms(), "a connected socket")

				var member *peer
				if reason != reasonShutdown && reason != DisconnectReasonPingTimeout { // else it ends too
					member = f.dial(nil)
					require.NoError(t, f.connect(member, "/").Join("a", "b"))
				}
				finish()
				got := receive(t, ended)
				require.Equal(t, reason, got.reason)
				require.Empty(t, got.rooms)
				require.ElementsMatch(t, []Room{s.ID(), "a", "b"}, got.last)
				require.NoError(t, got.err)
				if member != nil {
					require.Equal(t, BroadcastResult{LocalRecipients: 1}, got.told)
					require.Equal(t, fmt.Sprintf(`2["news","%s"]`, s.ID()), member.next())
					_, err := news.EmitTo(bg, n.To(), "after")
					require.NoError(t, err)
					require.Equal(t, `2["news","after"]`, member.next(), "it was told once")
				}

				clear(got.last)
				require.ElementsMatch(t, []Room{s.ID(), "a", "b"}, s.LastRooms(), "the caller owns the result")
			})
		}
	})

	// A socket whose CONNECT has no answer yet is in the adapter once the middleware has passed.
	t.Run("pending", func(t *testing.T) {
		for reason, end := range map[string]func(p *peer, s *Socket){
			reasonClientDisconnect: func(p *peer, _ *Socket) { p.send("1") },
			reasonConnectTimeout:   func(_ *peer, s *Socket) { s.reject(reasonConnectTimeout, group{}) }, // as its deadline does
		} {
			f := start(t, Options{ConnectTimeout: time.Hour})
			n := f.namespace("/")
			middleware, onConnect := newHold(t), newHold(t)
			f.use(n, func(ctx context.Context, s *Socket, _ json.RawMessage) error {
				return errors.Join(s.Join("a"), middleware.run(ctx, s))
			})
			f.onConnect(n, onConnect.run)
			last := make(chan []Room, 4)
			require.NoError(t, n.OnDisconnect(func(_ context.Context, s *Socket, _ string) { last <- s.LastRooms() }))
			p := f.dial(nil)

			p.send("0")
			early := middleware.next()
			end(p, early)
			f.endedFor(early, reason)
			require.Nil(t, early.LastRooms(), "its middleware has not passed")
			middleware.let(nil)
			f.idle()
			require.Empty(t, last)

			p.send("0")
			middleware.next()
			middleware.let(nil)
			s := onConnect.next()
			require.NoError(t, s.Join("b"))
			require.Nil(t, s.LastRooms())
			end(p, s)
			f.endedFor(s, reason)
			onConnect.let(nil)
			require.ElementsMatch(t, []Room{s.ID(), "a", "b"}, receive(t, last))
		}
	})

	t.Run("in no room", func(t *testing.T) {
		f := start(t, Options{})
		f.namespace("/")
		s := f.connect(f.dial(nil), "/")
		require.NoError(t, s.Leave(s.ID()))
		require.NoError(t, s.Disconnect())
		require.Equal(t, []Room{}, s.LastRooms())
		for _, none := range []*Socket{nil, {}} {
			require.Nil(t, none.LastRooms())
		}

		f = start(t, Options{Adapter: func(ctx context.Context, n *Namespace) (Adapter, error) {
			return noRooms{newMemoryAdapter(n.LocalSockets())}, nil
		}})
		f.namespace("/")
		s = f.connect(f.dial(nil), "/")
		require.NoError(t, s.Disconnect())
		require.Equal(t, []Room{}, s.LastRooms(), "an adapter can answer nil")
	})

	// Rooms change while the socket ends. The observer, which owns its rooms, gets the same.
	t.Run("concurrent", func(t *testing.T) {
		var removed sync.Map
		f := start(t, Options{Adapter: func(_ context.Context, n *Namespace) (Adapter, error) {
			return removingAdapter{newMemoryAdapter(n.LocalSockets()), &removed}, nil
		}})
		f.namespace("/")
		stop, err := f.srv.Observe(Observer{Notify: func(o Observation) {
			if o.Kind != ObserveSocketDisconnected {
				return
			}
			if want, _ := removed.Load(o.Socket.ID()); !sameRooms(o.Rooms, want.([]Room)) {
				t.Errorf("the observer got %v, want %v", o.Rooms, want)
			}
			clear(o.Rooms)
		}})
		require.NoError(t, err)
		defer stop()
		p := f.dial(nil)
		for range 50 {
			s := f.connect(p, "/")
			var wg sync.WaitGroup
			for i := range 3 {
				wg.Go(func() {
					for j := 0; s.Join(Room(fmt.Sprint(i, j))) == nil; j++ {
						_ = s.Leave(Room(fmt.Sprint(i, j-2)))
					}
				})
			}
			require.NoError(t, s.Disconnect())
			got := s.LastRooms()
			wg.Wait()
			want, _ := removed.Load(s.ID())
			require.ElementsMatch(t, want, got)
			require.ElementsMatch(t, want, s.LastRooms())
			require.Equal(t, "1", p.next())
		}
	})
}

func sameRooms(a, b []Room) bool {
	return slices.Equal(sorted(slices.Clone(a)), sorted(slices.Clone(b)))
}

// clusterAdapter answers Sockets with a part of the cluster and an error.
type clusterAdapter struct {
	Adapter
	ids   []SocketID
	err   error
	rooms []Room
}

func (a *clusterAdapter) Sockets(_ context.Context, rooms []Room) ([]SocketID, error) {
	a.rooms = rooms
	return a.ids, a.err
}

func (a *clusterAdapter) Close() error { return nil }

// BenchmarkRoomLen counts a room of 1000 sockets, each of which has the request of a browser
// and a small value of SetData.
func BenchmarkRoomLen(b *testing.B) {
	const sockets = 1000
	_, n := quietServer(b, Options{})
	for range sockets {
		s := shaken(b, n, engineio.HandshakeRequest{
			URL: parseURL(b, "/socket.io/?EIO=4&transport=websocket"), Host: "example.test", RemoteAddr: "192.0.2.1:4000",
			Header: http.Header{
				"Accept-Encoding": {"gzip, deflate, br, zstd"}, "Accept-Language": {"en-US,en;q=0.9"},
				"Cache-Control": {"no-cache"}, "Connection": {"Upgrade"}, "Cookie": {"session=0123456789abcdef"},
				"Origin": {"https://example.test"}, "Sec-Websocket-Key": {"dGhlIHNhbXBsZSBub25jZQ=="},
				"Sec-Websocket-Version": {"13"}, "Upgrade": {"websocket"},
				"User-Agent": {"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36"},
			},
		}, "")
		require.NoError(b, s.Join("room"))
		SetData(s, map[string]int{"user": 1})
	}
	b.ReportAllocs()
	for b.Loop() {
		if count, err := n.RoomLen(bg, "room"); err != nil || count != sockets {
			b.Fatal(count, err)
		}
	}
}
