package socketio

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
)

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
