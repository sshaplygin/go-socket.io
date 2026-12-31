package socketio

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
)

// encodes is a value whose encoding is that of the function's result.
type encodes func() (any, error)

func (e encodes) MarshalJSON() ([]byte, error) {
	v, err := e()
	if err != nil {
		return nil, err
	}
	return json.Marshal(v)
}

// profile is data that the application changes while it is stored.
type profile struct {
	mu   sync.Mutex
	name string
}

func (p *profile) String() string { p.mu.Lock(); defer p.mu.Unlock(); return p.name }
func (p *profile) rename(name string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.name = name
}
func (p *profile) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]string{"name": p.String()})
}

func TestData(t *testing.T) {
	t.Run("types", func(t *testing.T) {
		f := start(t, Options{})
		f.namespace("/")
		s := f.connect(f.dial(nil), "/")
		_, ok := Data[any](s)
		require.False(t, ok, "nothing is stored")
		SetData(s, 7)
		n, ok := Data[int](s)
		require.True(t, ok)
		require.Equal(t, 7, n)
		text, ok := Data[string](s)
		require.False(t, ok, "another type")
		require.Empty(t, text)
		_, ok = Data[int64](s)
		require.False(t, ok)

		// The last value replaces the one before, and a pointer stays the same pointer.
		p := &profile{name: "first"}
		SetData(s, p)
		got, ok := Data[*profile](s)
		require.True(t, ok)
		require.Same(t, p, got)
		named, ok := Data[fmt.Stringer](s)
		require.True(t, ok, "an interface that the value implements")
		require.Equal(t, "first", named.String())
		_, ok = Data[int](s)
		require.False(t, ok)
	})

	// It is there from the first middleware to OnDisconnect, for this socket only.
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		f := start(t, Options{})
		n := f.namespace("/")
		f.namespace("/b")
		f.use(n, func(_ context.Context, s *Socket, _ json.RawMessage) error {
			SetData(s, []string{"middleware"})
			return nil
		})
		f.onConnect(n, func(_ context.Context, s *Socket) error {
			d, _ := Data[[]string](s)
			SetData(s, append(d, "OnConnect"))
			return nil
		})
		left := make(chan []string, 1)
		require.NoError(t, n.OnDisconnect(func(_ context.Context, s *Socket, _ string) {
			d, _ := Data[[]string](s)
			SetData(s, append(d, "OnDisconnect"))
			d, _ = Data[[]string](s)
			left <- d
		}))
		p := f.dial(tr)
		s, b := f.connect(p, "/"), f.connect(p, "/b")
		_, ok := Data[[]string](b)
		require.False(t, ok, "another namespace")
		found, err := n.adapter.FetchSockets(bg, BroadcastOptions{})
		require.NoError(t, err)
		require.Len(t, found, 1)
		require.Equal(t, s.ID(), found[0].ID)
		require.Equal(t, `["middleware","OnConnect"]`, string(found[0].Data))
		require.Contains(t, string(found[0].Handshake), `"x-test":"yes"`)
		p.send("1")
		require.Equal(t, []string{"middleware", "OnConnect", "OnDisconnect"}, receive(t, left))
	})

	// The value is encoded at each call, not when it is stored.
	t.Run("changed after SetData", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		s := f.connect(f.dial(nil), "/")
		p := &profile{name: "first"}
		SetData(s, p)
		p.rename("second")
		r, _ := snapshot(t, s)
		require.JSONEq(t, `{"name":"second"}`, string(r.Data))
		p.rename("third")
		found, err := n.adapter.FetchSockets(bg, BroadcastOptions{Rooms: []Room{s.ID()}})
		require.NoError(t, err)
		require.JSONEq(t, `{"name":"third"}`, string(found[0].Data))
	})

	// A value without an encoding hides nothing but itself, and is logged once.
	t.Run("without an encoding", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		s := f.connect(f.dial(nil), "/")
		other := f.connect(f.dial(nil), "/")
		SetData(other, 1)
		fails := func() {
			t.Helper()
			r, h := snapshot(t, s)
			require.Nil(t, r.Data)
			require.NotEmpty(t, h)
			found, err := n.adapter.FetchSockets(bg, BroadcastOptions{})
			require.NoError(t, err)
			require.Len(t, found, 2)
			for _, r := range found {
				require.Equal(t, r.ID == other.ID(), r.Data != nil)
			}
			count, err := n.RoomLen(bg, s.ID())
			require.NoError(t, err)
			require.Equal(t, 1, count)
		}
		none := encodes(func() (any, error) { return nil, errors.New("no JSON") })
		_, err := json.Marshal(none) // Go versions differ in the text
		require.ErrorContains(t, err, "no JSON")
		SetData(s, none)
		fails()
		failed := "WARN socketio: unhandled error nsp=/ err=" + err.Error()
		require.Equal(t, []string{failed}, f.log.all())
		SetData(s, make(chan int))
		require.Len(t, f.log.all(), 1, "SetData encodes nothing")
		fails()
		require.Equal(t, []string{failed, "WARN socketio: unhandled error nsp=/ err=json: unsupported type: chan int"}, f.log.all())
		SetData(s, "text")
		r, _ := snapshot(t, s)
		require.Equal(t, `"text"`, string(r.Data))
	})

	// The Error method and the log handler of a failed encoding run under no lock.
	t.Run("failure uses the socket", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		s := f.connect(f.dial(nil), "/")
		f.log.watch("socketio: unhandled error", func() { _ = s.Join("logged") })
		SetData(s, encodes(func() (any, error) {
			return nil, textError(func() string { _ = s.Join("Error"); return "failed" })
		}))
		_, err := n.Sockets(bg)
		require.NoError(t, err)
		require.Equal(t, []Room{"Error", "logged"}, roomsOf(s))
	})

	t.Run("blocked encoding", func(t *testing.T) { blockedEncoding(t, func(*fixture) {}) })
	t.Run("encoding uses the socket", func(t *testing.T) { busyEncoding(t, func(*fixture) {}) })

	t.Run("at the same time", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		s := f.connect(f.dial(nil), "/")
		SetData(s, 0)
		var wg sync.WaitGroup
		for i := range 4 {
			wg.Go(func() {
				for range 200 {
					SetData(s, i)
				}
			})
			wg.Go(func() {
				for range 200 {
					v, ok := Data[int](s)
					r, present := n.LocalSockets().Snapshot(s.ID())
					if !ok || v < 0 || v > 3 || !present || len(r.Data) != 1 {
						t.Errorf("data %v %v, snapshot %q %v", v, ok, r.Data, present)
					}
				}
			})
		}
		wg.Wait()
	})

	for name, s := range map[string]*Socket{"nil": nil, "zero": {}} {
		t.Run(name, func(t *testing.T) {
			SetData(s, 1)
			_, ok := Data[int](s)
			require.False(t, ok)
		})
	}
}

// blockedEncoding: a MarshalJSON that blocks delays its caller and nothing of the socket.
func blockedEncoding(t *testing.T, prepare func(*fixture)) {
	f := start(t, Options{Engine: engineio.Options{PingInterval: 10 * time.Millisecond, PingTimeout: time.Hour}})
	prepare(f)
	n := f.namespace("/")
	handled := make(chan *Socket, 1)
	require.NoError(t, NewEvent[string]("x").Handle(n, func(_ context.Context, s *Socket, _ string) error { handled <- s; return nil }))
	p := f.poller()
	f.waitStack("(*Session).ping(") // the PING waits for a poll and precedes the CONNECT ack
	s := f.join(p)
	h := newHold(t)
	SetData(s, encodes(func() (any, error) { return "encoded", h.run(bg, s) }))
	count := make(chan int, 1)
	go func() {
		n, _ := n.RoomLen(bg, s.ID())
		count <- n
	}()
	h.next()
	require.Equal(t, http.StatusOK, p.post(`42["x","1"]`))
	require.Same(t, s, receive(t, handled))
	for range 5 {
		require.Equal(t, []string{"2"}, p.raw())
		require.Equal(t, http.StatusOK, p.post("3"))
	}
	require.NoError(t, s.Join("a"))
	SetData(s, "another")
	require.Empty(t, count)
	h.let(nil)
	require.Equal(t, 1, receive(t, count))
}

// busyEncoding: a MarshalJSON uses its socket while an event of the socket arrives and is handled.
func busyEncoding(t *testing.T, prepare func(*fixture)) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		f := start(t, Options{})
		prepare(f)
		n := f.namespace("/")
		handled := make(chan struct{}, 1)
		require.NoError(t, NewEvent[string]("x").Handle(n, func(context.Context, *Socket, string) error { handled <- struct{}{}; return nil }))
		p := f.dial(tr)
		s := f.connect(p, "/")
		h := newHold(t)
		rooms := func() []Room {
			rooms := s.Rooms()
			slices.Sort(rooms)
			return rooms
		}
		SetData(s, encodes(func() (any, error) {
			before := rooms()
			err := news.Emit(bg, s, "before")
			_ = h.run(bg, s) // an event arrives and is handled
			return [][]Room{before, rooms()}, errors.Join(err, news.Emit(bg, s, "after"))
		}))
		type result struct {
			found []RemoteSocket
			err   error
		}
		done := make(chan result, 1)
		go func() {
			found, err := n.adapter.FetchSockets(bg, BroadcastOptions{})
			done <- result{found, err}
		}()
		h.next()
		p.send(`2["x","1"]`)
		receive(t, handled)
		require.NoError(t, s.Join(s.ID()+"+"))
		h.let(nil)
		got := receive(t, done)
		require.NoError(t, got.err)
		require.Len(t, got.found, 1)
		require.JSONEq(t, fmt.Sprintf(`[[%q],[%q,%q]]`, s.ID(), s.ID(), s.ID()+"+"), string(got.found[0].Data))
		require.Equal(t, `2["news","before"]`, p.next())
		require.Equal(t, `2["news","after"]`, p.next())
	})
}
