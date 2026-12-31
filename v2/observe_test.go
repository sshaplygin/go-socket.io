package socketio

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// sightings keeps what an Observer got. It copies the packets, which are borrowed.
type sightings struct {
	stop func()

	mu  sync.Mutex
	all []Observation
}

func (g *sightings) notify(o Observation) {
	o.Packet.Data = slices.Clone(o.Packet.Data)
	attachments := make([][]byte, len(o.Packet.Attachments))
	for i, b := range o.Packet.Attachments {
		attachments[i] = slices.Clone(b)
	}
	o.Packet.Attachments = attachments
	g.mu.Lock()
	defer g.mu.Unlock()
	g.all = append(g.all, o)
}

func watchServer(t testing.TB, srv *Server, events bool) *sightings {
	t.Helper()
	g := &sightings{}
	stop, err := srv.Observe(Observer{Notify: g.notify, Events: events})
	require.NoError(t, err)
	g.stop = stop
	return g
}

func (g *sightings) list() []Observation {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.all)
}

// take returns the observations since the last call as text, in the order of the calls. The ID of a
// socket in names is written as its name.
func (g *sightings) take(names map[SocketID]string) []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	lines := make([]string, len(g.all))
	for i, o := range g.all {
		lines[i] = sight(o, names)
	}
	g.all = nil
	return lines
}

var kindNames = map[ObservationKind]string{
	ObserveNamespaceCreated: "namespace", ObserveSocketConnected: "connected", ObserveSocketDisconnected: "disconnected",
	ObserveRoomJoined: "joined", ObserveRoomLeft: "left", ObserveDataUpdated: "data",
	ObserveEventReceived: "received", ObserveEventSent: "sent", ObserveNamespaceRemoved: "removed",
}

func sight(o Observation, names map[SocketID]string) string {
	name := func(r Room) string {
		if n, ok := names[r]; ok {
			return n
		}
		return string(r)
	}
	line := kindNames[o.Kind]
	if o.Socket != nil {
		line += " " + name(o.Socket.id)
	}
	line += " " + o.Info.Namespace
	if o.Rooms != nil {
		rooms := make([]string, len(o.Rooms))
		for i, r := range o.Rooms {
			rooms[i] = name(r)
		}
		slices.Sort(rooms)
		line += fmt.Sprint(" ", rooms)
	}
	if o.Room != "" {
		line += " " + name(o.Room)
	}
	if o.Reason != "" {
		line += " (" + o.Reason + ")"
	}
	if o.Packet.Data != nil {
		if o.Packet.ID != nil {
			line += fmt.Sprint(" #", *o.Packet.ID)
		}
		line += " " + string(o.Packet.Data)
		for _, b := range o.Packet.Attachments {
			line += "+" + string(b)
		}
	}
	return line
}

// TestObserver has every kind of observation, in the order of the calls for one socket.
func TestObserver(t *testing.T) {
	overTransports(t, func(t *testing.T, tr transport.Transport) {
		f := start(t, Options{})
		g := watchServer(t, f.srv, true)
		states := watchServer(t, f.srv, false)
		n := f.namespace("chat")
		require.Same(t, n, f.namespace("/chat"))
		require.Equal(t, []string{"namespace /chat"}, g.take(nil))

		// What a middleware and OnConnect do is part of the connection.
		f.use(n, func(_ context.Context, s *Socket, _ json.RawMessage) error {
			SetData(s, 1)
			return s.Join("early", "forgotten")
		}, func(_ context.Context, s *Socket, _ json.RawMessage) error { return s.Leave("forgotten") })
		f.onConnect(n, func(ctx context.Context, s *Socket) error {
			SetData(s, 2)
			return errors.Join(s.Join("on"), news.Emit(ctx, s, "held"), NewEvent[Binary]("bin").Emit(ctx, s, Binary("ab")))
		})
		handled := make(chan struct{}, 8)
		echo := NewAckEvent[string, string]("echo")
		require.NoError(t, echo.Handle(n, func(_ context.Context, _ *Socket, v string) (string, error) {
			handled <- struct{}{}
			return v, nil
		}))
		p := f.dial(tr)
		s := f.connect(p, "/chat")
		names := map[SocketID]string{s.ID(): "A"}
		require.Equal(t, []string{
			"connected A /chat [A early on]", `sent A /chat ["news","held"]`,
			`sent A /chat ["bin",{"_placeholder":true,"num":0}]+ab`,
		}, g.take(names))
		require.Equal(t, `2/chat,["news","held"]`, p.next())
		require.Contains(t, p.next(), "+ab")

		// Only actual changes of the rooms.
		require.NoError(t, s.Join("early", "x", "y", "x"))
		require.NoError(t, s.Join("x"))
		require.NoError(t, s.Join())
		require.NoError(t, s.Leave("x", "never", "x"))
		require.NoError(t, n.LocalSockets().(LocalCommander).Join(s.ID(), []Room{"z"}))
		require.Equal(t, []string{"joined A /chat x", "joined A /chat y", "left A /chat x", "joined A /chat z"}, g.take(names))
		require.NoError(t, s.LeaveAll())
		left := g.take(names)
		slices.Sort(left)
		require.Equal(t, []string{"left A /chat early", "left A /chat on", "left A /chat y", "left A /chat z"}, left)
		SetData(s, 3)
		require.Equal(t, []string{"data A /chat"}, g.take(names))

		// Events with and without a handler; no acknowledgement is an event.
		p.send(`2/chat,7["echo","v"]`)
		receive(t, handled)
		require.Equal(t, `3/chat,7[null,"v"]`, p.next())
		p.send(`51-/chat,["unknown",{"_placeholder":true,"num":0}]`, "cd")
		p.alive()
		require.Equal(t, []string{
			`received A /chat #7 ["echo","v"]`, `received A /chat ["unknown",{"_placeholder":true,"num":0}]+cd`,
		}, g.take(names))
		done := request(bg, s, "v")
		require.Equal(t, `2/chat,0["ask","v"]`, p.next())
		p.send(`3/chat,0[null,"answer"]`)
		require.Equal(t, answer{value: "answer"}, receive(t, done))
		require.Equal(t, []string{`sent A /chat #0 ["ask","v"]`}, g.take(names))

		// Once for each recipient of a broadcast.
		q := f.dial(tr)
		other := f.connect(q, "/chat")
		names[other.ID()] = "B"
		g.take(names)
		_, err := news.EmitTo(bg, n.To(), "all")
		require.NoError(t, err)
		require.NoError(t, n.LocalSockets().Deliver(bg, other.ID(), event(`["one",1]`)))
		sent := g.take(names)
		require.Equal(t, `sent B /chat ["one",1]`, sent[2])
		slices.Sort(sent)
		require.Equal(t, []string{`sent A /chat ["news","all"]`, `sent B /chat ["news","all"]`, `sent B /chat ["one",1]`}, sent)

		// The end: by the server, by the client and of the connection.
		require.NoError(t, s.Join("last"))
		require.NoError(t, s.Disconnect())
		require.NoError(t, s.Disconnect())
		SetData(s, 4)
		require.ErrorIs(t, s.Join("late"), ErrSocketClosed)
		require.ErrorIs(t, news.Emit(bg, s, "late"), ErrSocketClosed)
		q.send("1/chat,")
		f.endedFor(other, reasonClientDisconnect)
		require.Equal(t, []string{
			"joined A /chat last", "disconnected A /chat [A last] (server namespace disconnect)",
			"disconnected B /chat [B early on] (client namespace disconnect)",
		}, g.take(names))
		for range 4 { // two from OnConnect and the broadcasts
			require.Contains(t, q.next(), "/chat,[")
		}
		third := f.connect(q, "/chat")
		names[third.ID()] = "C"
		g.take(names)
		require.NoError(t, q.conn.Close())
		f.endedFor(third, reasonTransportClose)
		require.Equal(t, []string{"disconnected C /chat [C early on] (transport close)"}, g.take(names))

		// The other observer got the same changes without the events, each with its own rooms.
		var last Watermark
		for _, o := range states.list() {
			require.Less(t, o.Kind, ObserveEventReceived)
			require.Greater(t, o.Watermark, last)
			last = o.Watermark
			require.False(t, o.Time.IsZero())
			if o.Socket == nil {
				require.Equal(t, SocketInfo{Namespace: "/chat"}, o.Info)
				continue
			}
			require.Equal(t, o.Socket.info(), o.Info)
			clear(o.Rooms)
		}
		require.Equal(t, last, f.srv.Snapshot(0).Watermark)

		// After stop neither changes nor events.
		g.stop()
		g.stop()
		states.stop()
		require.Nil(t, f.srv.changes.observers.Load())
		require.Nil(t, f.srv.changes.events.Load())
		f.connect(f.dial(tr), "/chat")
		require.Empty(t, g.take(nil))
	})

	// The rooms that an observation has belong to its observer.
	t.Run("own rooms", func(t *testing.T) {
		srv, _ := quietServer(t, Options{})
		seen := make([][]Room, 0, 3)
		for range 3 {
			stop, err := srv.Observe(Observer{Notify: func(o Observation) {
				if o.Kind == ObserveSocketConnected {
					seen = append(seen, slices.Clone(o.Rooms))
					clear(o.Rooms)
				}
			}})
			require.NoError(t, err)
			defer stop()
		}
		s := quietSockets(t, srv, 1)[0]
		own := []Room{s.ID()}
		require.Equal(t, [][]Room{own, own, own}, seen)
		require.Equal(t, own, s.Rooms())
	})

	// A client that is rejected, leaves early or is refused is never reported, nor are its rooms,
	// its data and what was sent to it.
	t.Run("no CONNECT ack", func(t *testing.T) {
		f := start(t, Options{})
		n := f.namespace("/")
		hold := newHold(t)
		f.use(n, func(_ context.Context, s *Socket, _ json.RawMessage) error { return s.Join("a") })
		f.onConnect(n, hold.run)
		g := watchServer(t, f.srv, true)
		p := f.dial(nil)
		pending := func() *Socket {
			p.send("0")
			s := hold.next()
			require.NoError(t, s.Join("b"))
			require.NoError(t, s.Leave("a"))
			SetData(s, 1)
			require.NoError(t, news.Emit(bg, s, "x"))
			require.Empty(t, f.srv.Snapshot(10, s).Sockets)
			require.Equal(t, []NamespaceInfo{{Name: "/"}}, f.srv.Namespaces())
			return s
		}
		pending()
		hold.let(errors.New("no"))
		require.Equal(t, `4{"message":"no"}`, p.next())
		s := pending()
		p.send("1")
		f.endedFor(s, reasonClientDisconnect)
		hold.let(nil)
		p.send("0/none,")
		require.Contains(t, p.next(), "4/none,")
		require.Empty(t, g.take(nil))
		require.Empty(t, f.srv.Snapshot(10).Sockets)
	})

	// An event that the full handler queue cannot take was received as well, before the end.
	t.Run("full handler queue", func(t *testing.T) {
		f := start(t, Options{HandlerQueueEvents: 1})
		n := f.namespace("/")
		hold := f.blocker(n)
		p := f.dial(nil)
		s := f.connect(p, "/")
		g := watchServer(t, f.srv, true)
		p.send(`2["x",1]`)
		hold.next()
		p.send(`2["x",2]`)
		p.send(`2["x",3]`)
		f.endedFor(s, reasonHandlerQueueFull)
		require.Equal(t, []string{
			`received A / ["x",1]`, `received A / ["x",2]`, `received A / ["x",3]`, "disconnected A / [A] (handler queue full)",
		}, g.take(map[SocketID]string{s.ID(): "A"}))
	})

	// The outbound queue takes a message or it was not sent.
	t.Run("full outbound queue", func(t *testing.T) {
		srv, _ := quietServer(t, Options{OutboundQueueGroups: 2})
		s := quietSockets(t, srv, 1)[0]
		g := watchServer(t, srv, true)
		require.NoError(t, news.Emit(bg, s, "1"))
		require.NoError(t, news.Emit(bg, s, "2"))
		require.ErrorIs(t, news.Emit(bg, s, "3"), ErrWriteBufferFull)
		require.Equal(t, []string{
			`sent A / ["news","1"]`, `sent A / ["news","2"]`, "disconnected A / [A] (write buffer full)",
		}, g.take(map[SocketID]string{s.ID(): "A"}))
	})
}

// TestObserverNamespaces: the creation of a namespace is reported once, before anybody finds the
// namespace, and only when it is registered.
func TestObserverNamespaces(t *testing.T) {
	fail := atomic.Bool{}
	fail.Store(true)
	entered, resume := make(chan struct{}), make(chan struct{})
	f := start(t, Options{Adapter: func(ctx context.Context, n *Namespace) (Adapter, error) {
		if n.Name() == "/b" && fail.Load() {
			return nil, errors.New("failed")
		}
		if n.Name() == "/slow" {
			entered <- struct{}{}
			<-resume
		}
		return MemoryAdapter(ctx, n)
	}})
	early := make(chan *Namespace, 8)
	_, err := f.srv.Observe(Observer{Notify: func(o Observation) {
		n, _ := f.srv.lookup(o.Info.Namespace)
		early <- n
	}})
	require.NoError(t, err)
	g := watchServer(t, f.srv, false)
	require.Empty(t, f.srv.Namespaces())
	_, err = f.srv.Namespace(bg, "/b")
	require.ErrorContains(t, err, "failed")
	require.Empty(t, g.take(nil))
	fail.Store(false)
	for _, name := range []string{"/b", "/", "/b", "/a"} {
		f.namespace(name)
	}
	require.Equal(t, []string{"namespace /b", "namespace /", "namespace /a"}, g.take(nil))
	for range 3 {
		require.Nil(t, receive(t, early), "a CONNECT finds the namespace before it was reported")
	}
	infos := []NamespaceInfo{{Name: "/"}, {Name: "/a"}, {Name: "/b"}}
	require.Equal(t, infos, f.srv.Namespaces())
	require.Equal(t, infos, f.srv.Snapshot(0).Namespaces)

	// Shutdown overtakes a creation.
	failed := make(chan error, 1)
	go func() { _, err := f.srv.Namespace(bg, "/slow"); failed <- err }()
	receive(t, entered)
	require.Equal(t, infos, f.srv.Namespaces())
	require.NoError(t, f.srv.Close())
	close(resume)
	require.ErrorIs(t, receive(t, failed), ErrNamespaceClosed)
	require.Empty(t, g.take(nil))
	require.Equal(t, infos, f.srv.Namespaces())
}

// TestObserverRegistration has the errors of Observe and what a registration sees of Shutdown.
func TestObserverRegistration(t *testing.T) {
	f := start(t, Options{})
	f.namespace("/")
	s := f.connect(f.dial(nil), "/")
	require.NoError(t, s.Join("a"))
	stop, err := f.srv.Observe(Observer{})
	require.ErrorIs(t, err, errNilCallback)
	require.Nil(t, stop)
	g := watchServer(t, f.srv, true)
	require.NoError(t, f.srv.Shutdown(bg))
	require.Equal(t, []string{"disconnected A / [A a] (server shutting down)"}, g.take(map[SocketID]string{s.ID(): "A"}))
	stop, err = f.srv.Observe(Observer{Notify: g.notify})
	require.ErrorIs(t, err, ErrNamespaceClosed)
	require.Nil(t, stop)
	g.stop()
	require.Equal(t, []NamespaceInfo{{Name: "/"}}, f.srv.Snapshot(10, s).Namespaces)
	require.Empty(t, f.srv.Snapshot(10, s).Sockets)

	for name, srv := range map[string]*Server{"nil": nil, "zero": {}} {
		t.Run(name, func(t *testing.T) {
			_, err := srv.Observe(Observer{Notify: g.notify})
			require.ErrorIs(t, err, ErrNamespaceClosed)
			require.Equal(t, Snapshot{}, srv.Snapshot(1, s))
			require.Nil(t, srv.Namespaces())
		})
	}
}

// TestObserverSnapshot has the selection of Server.Snapshot.
func TestObserverSnapshot(t *testing.T) {
	srv, _ := quietServer(t, Options{})
	b, err := srv.Namespace(bg, "/b")
	require.NoError(t, err)
	s := quietSockets(t, srv, 5)
	other := quietSocket(srv, "b", b.name)
	require.NoError(t, s[3].Join("room"))
	foreign, _ := quietServer(t, Options{})
	stranger := quietSockets(t, foreign, 1)[0]
	require.NoError(t, s[1].Disconnect())

	chosen := func(limit int, include ...*Socket) []*Socket {
		t.Helper()
		snap := srv.Snapshot(limit, include...)
		require.Equal(t, []NamespaceInfo{{Name: "/", Sockets: 4}, {Name: "/b", Sockets: 1}}, snap.Namespaces)
		require.Equal(t, snap.Namespaces, srv.Namespaces())
		sockets := make([]*Socket, len(snap.Sockets))
		for i, x := range snap.Sockets {
			sockets[i] = x.Socket
			require.Equal(t, x.Socket.info(), x.Info)
			require.ElementsMatch(t, x.Socket.Rooms(), x.Rooms)
			require.NotContains(t, sockets[:i], x.Socket)
		}
		return sockets
	}
	all := []*Socket{s[0], s[2], s[3], s[4], other}
	require.ElementsMatch(t, all, chosen(100))
	require.ElementsMatch(t, all, chosen(5))
	require.Len(t, chosen(3), 3)
	require.Empty(t, chosen(0, s[0]))
	require.Empty(t, chosen(-1, s[0]))
	require.Equal(t, []*Socket{other, s[3]}, chosen(2, nil, other, &Socket{}, stranger, s[1], other, s[3], s[4]))
	got := chosen(4, other, s[4])
	require.Equal(t, []*Socket{other, s[4]}, got[:2])
	require.Len(t, got, 4)
	got = chosen(100, other, s[4])
	require.Equal(t, []*Socket{other, s[4]}, got[:2])
	require.ElementsMatch(t, all, got)

	// The caller owns the rooms.
	clear(srv.Snapshot(1, s[3]).Sockets[0].Rooms)
	require.ElementsMatch(t, []Room{s[3].ID(), "room"}, s[3].Rooms())
}

// TestObserverSocketSnapshot: Socket.Snapshot is that of LocalSockets, and goes on after the end.
func TestObserverSocketSnapshot(t *testing.T) {
	f := start(t, Options{})
	n := f.namespace("/")
	hold := newHold(t)
	f.use(n, hold.middleware)
	p := f.dial(nil)
	p.send("0")
	s := hold.next()
	SetData(s, "x")
	require.NoError(t, s.Join("a"))
	check := func() {
		t.Helper()
		got := s.Snapshot()
		require.Equal(t, s.ID(), got.ID)
		require.Empty(t, got.Rooms)
		require.Equal(t, `"x"`, string(got.Data))
		require.Contains(t, string(got.Handshake), `"x-test":"yes"`)
	}
	check()
	hold.let(nil)
	ackedID(t, "0", p.next())
	want, ok := n.LocalSockets().Snapshot(s.ID())
	require.True(t, ok)
	got := s.Snapshot()
	require.ElementsMatch(t, []Room{s.ID(), "a"}, got.Rooms)
	want.Rooms, got.Rooms = nil, nil
	require.Equal(t, want, got)
	require.NoError(t, s.Disconnect())
	check()
	for _, s := range []*Socket{nil, {}} {
		require.Equal(t, RemoteSocket{}, s.Snapshot())
	}
}

// TestObserverEncoding repeats the MarshalJSON cases of TestData with an observer.
func TestObserverEncoding(t *testing.T) {
	observed := func(f *fixture) { watchServer(f.t, f.srv, true) }
	t.Run("blocked encoding", func(t *testing.T) { blockedEncoding(t, observed) })
	t.Run("encoding uses the socket", func(t *testing.T) { busyEncoding(t, observed) })
}

// roomsAdapter is a memory adapter whose SocketRooms calls before while that is set.
type roomsAdapter struct {
	*memoryAdapter
	before *atomic.Pointer[func()]
}

func (a roomsAdapter) SocketRooms(sid SocketID) []Room {
	if before := a.before.Load(); before != nil {
		(*before)()
	}
	return a.memoryAdapter.SocketRooms(sid)
}

// TestObserverSnapshotRunning stops a snapshot while it copies the rooms: no change of the state
// completes, and events, broadcasts and lookups go on.
func TestObserverSnapshotRunning(t *testing.T) {
	var before atomic.Pointer[func()]
	f := start(t, Options{Adapter: func(_ context.Context, n *Namespace) (Adapter, error) {
		return roomsAdapter{newMemoryAdapter(n.LocalSockets()), &before}, nil
	}})
	n := f.namespace("/")
	handled := make(chan struct{}, 1)
	f.raw(n, func(context.Context, *Socket, RawEvent) error { handled <- struct{}{}; return nil })
	p, q := f.dial(nil), f.dial(nil)
	s, busy, stores := f.connect(p, "/"), f.connect(q, "/"), f.connect(f.dial(nil), "/")
	g := watchServer(t, f.srv, false)

	copying, resume := make(chan struct{}, 8), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	t.Cleanup(release)
	block := func() { copying <- struct{}{}; <-resume }
	before.Store(&block)
	taken := make(chan Snapshot, 1)
	go func() { taken <- f.srv.Snapshot(10) }()
	receive(t, copying)
	joined := make(chan error, 1)
	go func() { joined <- busy.Join("late") }()
	f.waitStack("(*Socket).moveRooms(", "RLock")
	stored := make(chan struct{})
	go func() { defer close(stored); SetData(stores, 1) }()
	f.waitStack("(*Socket).setData(", "RLock")

	p.send(`2["x"]`)
	receive(t, handled)
	require.NoError(t, news.Emit(bg, s, "v"))
	require.Equal(t, `2["news","v"]`, p.next())
	result, err := news.EmitTo(bg, n.To(s.ID()), "all")
	require.NoError(t, err)
	require.Equal(t, 1, result.LocalRecipients)
	require.Equal(t, `2["news","all"]`, p.next())
	require.Equal(t, []NamespaceInfo{{Name: "/", Sockets: 3}}, f.srv.Namespaces())
	require.Same(t, n, f.namespace("/"))
	require.Same(t, busy, n.socket(busy.ID()))
	require.Empty(t, joined)
	require.Empty(t, g.list())

	before.Store(nil)
	release()
	snap := receive(t, taken)
	require.NoError(t, receive(t, joined))
	receive(t, stored)
	require.Len(t, snap.Sockets, 3)
	for _, x := range snap.Sockets {
		require.Equal(t, []Room{x.Socket.ID()}, x.Rooms)
	}
	require.Len(t, g.list(), 2)
	for _, o := range g.list() {
		require.Greater(t, o.Watermark, snap.Watermark)
	}
}

// joinAdapter is a memory adapter whose AddAll calls before while that is set.
type joinAdapter struct {
	*memoryAdapter
	before *atomic.Pointer[func()]
}

func (a joinAdapter) AddAll(sid SocketID, rooms []Room) {
	if before := a.before.Load(); before != nil {
		(*before)()
	}
	a.memoryAdapter.AddAll(sid, rooms)
}

// waits runs f and reports whether it waits for a change that is running, and not returns. ended is
// closed when f has returned.
func waits(t *testing.T, srv *Server, f func()) (waiting bool, ended <-chan struct{}) {
	t.Helper()
	done := make(chan struct{})
	go func() { defer close(done); f() }()
	for start := time.Now(); time.Since(start) < waitFor; runtime.Gosched() {
		select {
		case <-done:
			return false, done
		default:
		}
		if !srv.changes.boundary.TryRLock() { // a writer refuses a reader, also one that only has the lock
			return true, done
		}
		srv.changes.boundary.RUnlock()
	}
	t.Fatal("timed out")
	return false, nil
}

// TestObserverBoundary stops a change while it runs: Observe and stop return after it. A change reports
// inside the boundary, which no writer can then have.
func TestObserverBoundary(t *testing.T) {
	t.Run("Observe", func(t *testing.T) {
		var before atomic.Pointer[func()]
		srv, _ := quietServer(t, Options{Adapter: func(_ context.Context, n *Namespace) (Adapter, error) {
			return joinAdapter{newMemoryAdapter(n.LocalSockets()), &before}, nil
		}})
		s := quietSockets(t, srv, 1)[0]
		joining, resume := make(chan struct{}), make(chan struct{})
		block := func() { joining <- struct{}{}; <-resume }
		before.Store(&block)
		joined := make(chan error, 1)
		go func() { joined <- s.Join("a") }()
		receive(t, joining)
		g := &sightings{}
		waiting, observing := waits(t, srv, func() {
			if _, err := srv.Observe(Observer{Notify: g.notify}); err != nil {
				t.Error(err)
			}
		})
		close(resume)
		require.NoError(t, receive(t, joined))
		receive(t, observing)
		if !waiting && len(g.list()) == 0 {
			t.Error("a change that completed after Observe had returned was not observed")
		}
	})
	for name, change := range map[string]func(*Server, *Socket){
		"connection": func(srv *Server, _ *Socket) { quietSocket(srv, "new", "/") },
		"join":       func(_ *Server, s *Socket) { _ = s.Join("a") },
		"data":       func(_ *Server, s *Socket) { SetData(s, 1) },
		"end":        func(_ *Server, s *Socket) { _ = s.Disconnect() },
	} {
		t.Run("stop/"+name, func(t *testing.T) {
			srv, _ := quietServer(t, Options{})
			s := quietSockets(t, srv, 1)[0]
			reporting, resume := make(chan struct{}), make(chan struct{})
			var outside atomic.Bool
			stop, err := srv.Observe(Observer{Notify: func(Observation) {
				if srv.changes.boundary.TryLock() {
					srv.changes.boundary.Unlock()
					outside.Store(true)
				}
				reporting <- struct{}{}
				<-resume
			}})
			require.NoError(t, err)
			changed := make(chan struct{})
			go func() { defer close(changed); change(srv, s) }()
			receive(t, reporting)
			waiting, stopped := waits(t, srv, stop)
			close(resume)
			receive(t, stopped)
			receive(t, changed)
			if !waiting {
				t.Error("stop has returned while Notify ran")
			}
			if outside.Load() {
				t.Error("the change was reported outside the boundary")
			}
		})
	}
}

// TestObserverStopOfOne: the stop of an observer leaves another one of the same kind registered.
func TestObserverStopOfOne(t *testing.T) {
	srv, _ := quietServer(t, Options{})
	s := quietSockets(t, srv, 1)[0]
	names := map[SocketID]string{s.ID(): "A"}
	first, second := watchServer(t, srv, true), watchServer(t, srv, true)
	change := func() {
		t.Helper()
		require.NoError(t, s.Join("a"))
		require.NoError(t, news.Emit(bg, s, "v"))
		require.NoError(t, s.Leave("a"))
	}
	all := []string{"joined A / a", `sent A / ["news","v"]`, "left A / a"}
	change()
	require.Equal(t, all, first.take(names))
	require.Equal(t, all, second.take(names))
	first.stop()
	first.stop()
	change()
	require.Empty(t, first.take(names))
	require.Equal(t, all, second.take(names))
	second.stop()
	change()
	require.Empty(t, second.take(names))

	// The newer one stops and the older one stays.
	older, newer := watchServer(t, srv, true), watchServer(t, srv, true)
	newer.stop()
	change()
	require.Empty(t, newer.take(names))
	require.Equal(t, all, older.take(names))
}

// TestObserverWatermark: the changes count without an observer too, so that two snapshots with
// a change between them have different watermarks.
func TestObserverWatermark(t *testing.T) {
	srv, _ := quietServer(t, Options{})
	at := srv.Snapshot(0).Watermark
	later := func(change string) {
		t.Helper()
		now := srv.Snapshot(0).Watermark
		require.Greater(t, now, at, change)
		at = now
	}
	s := quietSockets(t, srv, 1)[0]
	later("connection")
	require.NoError(t, s.Join("a"))
	later("join")
	require.NoError(t, s.Leave("a"))
	later("leave")
	SetData(s, 1)
	later("data")
	require.NoError(t, s.Disconnect())
	later("end")
	_, err := srv.Namespace(bg, "/b")
	require.NoError(t, err)
	later("namespace")
}

// TestObserverFlush: once Flush has returned, the socket is in every snapshot, also when the call
// began before the CONNECT ack: it does not return while the connection is reported.
func TestObserverFlush(t *testing.T) {
	f := start(t, Options{})
	n := f.namespace("/")
	hold := newHold(t)
	f.onConnect(n, hold.run)
	reporting, resume := make(chan struct{}, 8), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	t.Cleanup(release)
	_, err := f.srv.Observe(Observer{Notify: func(Observation) { reporting <- struct{}{}; <-resume }})
	require.NoError(t, err)
	p := f.dial(nil)
	p.send("0")
	s := hold.next()
	flushed := f.flushing(bg, s)
	hold.let(nil)
	receive(t, reporting)
	ackedID(t, "0", p.next())
	f.queued(s.ses, 0) // the ack was written
	require.Empty(t, flushed)
	release()
	require.NoError(t, receive(t, flushed))
	snap := f.srv.Snapshot(1, s)
	require.Len(t, snap.Sockets, 1)
	require.Same(t, s, snap.Sockets[0].Socket)
}

// quietSocket connects a socket to nsp on a session of its own. It returns nil when the server
// has ended.
func quietSocket(srv *Server, id, nsp string) *Socket {
	ses := newSession(srv, quietConn{id: id})
	if !srv.track(ses) {
		return nil
	}
	_ = ses.handle(parser.Packet{Type: parser.Connect, Namespace: nsp})
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.sockets[nsp]
}

// model is the state of a server that snapshots and observations describe.
type model struct {
	namespaces map[string]int // the connected sockets
	sockets    map[*Socket]map[Room]bool
}

func modelOf(snap Snapshot) model {
	m := model{map[string]int{}, map[*Socket]map[Room]bool{}}
	for _, n := range snap.Namespaces {
		m.namespaces[n.Name] = n.Sockets
	}
	for _, s := range snap.Sockets {
		m.sockets[s.Socket] = roomSet(s.Rooms)
	}
	return m
}

func roomSet(rooms []Room) map[Room]bool {
	set := map[Room]bool{}
	for _, r := range rooms {
		set[r] = true
	}
	return set
}

// equals does not print the sockets, which would not end.
func (m model) equals(t testing.TB, want model) {
	t.Helper()
	require.Equal(t, want.namespaces, m.namespaces)
	require.Equal(t, len(want.sockets), len(m.sockets), "sockets")
	for s, rooms := range want.sockets {
		require.Equal(t, rooms, m.sockets[s], "the rooms of %s", s.id)
	}
}

// apply changes m by o. A change that m has already, or that needs another one first, is an error.
func (m model) apply(o Observation) error {
	rooms, connected := m.sockets[o.Socket]
	wrong := false
	switch o.Kind {
	case ObserveNamespaceCreated:
		_, wrong = m.namespaces[o.Info.Namespace]
		m.namespaces[o.Info.Namespace] = 0
	case ObserveNamespaceRemoved:
		n, known := m.namespaces[o.Info.Namespace]
		wrong = !known || n != 0
		delete(m.namespaces, o.Info.Namespace)
	case ObserveSocketConnected:
		_, known := m.namespaces[o.Info.Namespace]
		wrong = connected || !known
		m.sockets[o.Socket] = roomSet(o.Rooms)
		m.namespaces[o.Info.Namespace]++
	case ObserveSocketDisconnected:
		wrong = !connected || !maps.Equal(rooms, roomSet(o.Rooms))
		delete(m.sockets, o.Socket)
		m.namespaces[o.Info.Namespace]--
	case ObserveRoomJoined:
		if wrong = !connected || rooms[o.Room]; !wrong {
			rooms[o.Room] = true
		}
	case ObserveRoomLeft:
		wrong = !connected || !rooms[o.Room]
		delete(rooms, o.Room)
	case ObserveDataUpdated:
		wrong = !connected
	}
	if wrong {
		return fmt.Errorf("%d: %s does not follow", o.Watermark, sight(o, nil))
	}
	return nil
}

// replay applies the changes above from up to upTo to m, in the order of their watermarks.
func (m model) replay(t testing.TB, seen []Observation, from, upTo Watermark) {
	t.Helper()
	seen = slices.DeleteFunc(slices.Clone(seen), func(o Observation) bool { return o.Watermark <= from || o.Watermark > upTo })
	slices.SortFunc(seen, func(a, b Observation) int { return int(a.Watermark) - int(b.Watermark) })
	for i, o := range seen {
		if i > 0 {
			require.NotEqual(t, seen[i-1].Watermark, o.Watermark)
		}
		require.NoError(t, m.apply(o))
	}
}

const everything = 1 << 20 // sockets

// churn connects sockets, changes their rooms and data and ends them on several goroutines, until
// stop is called. stop returns when they have ended; some sockets stay.
func churn(t *testing.T, srv *Server) (stop func()) {
	var wg sync.WaitGroup
	var stopped atomic.Bool
	names := []string{"/", "/b", "/c"}
	for i := range 4 {
		wg.Go(func() {
			rnd := rand.New(rand.NewPCG(uint64(i), 1))
			var open []*Socket
			for round := 0; !stopped.Load(); round++ {
				if round%16 == 0 && round < 16*50 {
					if _, err := srv.Namespace(bg, fmt.Sprintf("/%d/%d", i%2, round)); err != nil {
						t.Error(err)
					}
				}
				if len(open) < 8 {
					s := quietSocket(srv, fmt.Sprint(i, "/", round), names[rnd.IntN(len(names))])
					if s == nil {
						t.Error("no socket")
						return
					}
					open = append(open, s)
				}
				k := rnd.IntN(len(open))
				s, room := open[k], Room(fmt.Sprint(rnd.IntN(4)))
				switch rnd.IntN(8) {
				case 0, 1:
					_ = s.Join(room, "both")
				case 2:
					_ = s.Leave(room)
				case 3:
					_ = s.LeaveAll()
				case 4:
					SetData(s, round)
				case 5: // two goroutines at one socket
					done := make(chan struct{})
					go func() { defer close(done); _ = s.Join(room) }()
					_ = s.Leave(room)
					<-done
				default:
					switch rnd.IntN(3) {
					case 0:
						_ = s.Disconnect()
					case 1:
						s.ses.end(reasonTransportClose)
					default:
						done := make(chan struct{})
						go func() {
							defer close(done)
							_ = s.ses.handle(parser.Packet{Type: parser.Disconnect, Namespace: s.nsp.name})
						}()
						_ = s.Join(room)
						<-done
					}
					s.ses.end(reasonTransportClose)
					open = slices.Delete(open, k, k+1)
				}
			}
		})
	}
	stop = sync.OnceFunc(func() { stopped.Store(true); wg.Wait() })
	t.Cleanup(stop)
	return stop
}

func churnServer(t *testing.T) *Server {
	srv, _ := quietServer(t, Options{})
	for _, name := range []string{"/b", "/c"} {
		_, err := srv.Namespace(bg, name)
		require.NoError(t, err)
	}
	return srv
}

// changedBy waits until n changes were made, unless churn has failed.
func changedBy(t *testing.T, srv *Server, n uint64) {
	t.Helper()
	for start := srv.changes.position.Load(); srv.changes.position.Load() < start+n; runtime.Gosched() {
		if t.Failed() {
			t.FailNow()
		}
	}
}

// TestObserverConverges: whenever a snapshot is taken, it is the state after every change up to its
// watermark, and the changes above it lead from there to the state at the end.
func TestObserverConverges(t *testing.T) {
	srv := churnServer(t)
	first := srv.Snapshot(everything)
	g := watchServer(t, srv, false)
	stop := churn(t, srv)
	snaps := make([]Snapshot, 25)
	for i := range snaps {
		changedBy(t, srv, 40)
		snaps[i] = srv.Snapshot(everything)
	}
	stop()
	last := srv.Snapshot(everything)
	seen := g.list()
	final := modelOf(last)
	require.NotEmpty(t, final.sockets)
	for _, snap := range append(snaps, last) {
		before := modelOf(first)
		before.replay(t, seen, first.Watermark, snap.Watermark)
		before.equals(t, modelOf(snap))
		after := modelOf(snap)
		after.replay(t, seen, snap.Watermark, last.Watermark)
		after.equals(t, final)
	}
}

// TestObserverChurn: the last observer stops and the first one registers again while the state
// changes. Each registration gets every change between two snapshots once, and none after stop.
func TestObserverChurn(t *testing.T) {
	srv := churnServer(t)
	stop := churn(t, srv)
	for range 100 {
		var late atomic.Bool
		g := &sightings{}
		end, err := srv.Observe(Observer{Events: true, Notify: func(o Observation) {
			if late.Load() && o.Watermark != 0 {
				t.Error("a change was reported after stop")
			}
			g.notify(o)
		}})
		require.NoError(t, err)
		from := srv.Snapshot(everything)
		changedBy(t, srv, 20)
		to := srv.Snapshot(everything)
		end()
		late.Store(true)
		m := modelOf(from)
		m.replay(t, g.list(), from.Watermark, to.Watermark)
		m.equals(t, modelOf(to))
	}
	stop()
	require.Nil(t, srv.changes.observers.Load())
	require.Nil(t, srv.changes.events.Load())
}
