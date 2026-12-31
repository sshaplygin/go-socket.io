package socketio

import (
	"cmp"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// Watermark is a position in the state changes of one Server. Greater is later. Watermarks
// of different Server values, or of a restarted process, do not compare.
type Watermark uint64

// ObservationKind tells what an Observation reports.
type ObservationKind int

// The state changes have a watermark, the two event kinds have none. Kinds can be added.
const (
	// ObserveNamespaceCreated: a namespace is registered. It comes before every observation of
	// a socket of the namespace, and before the call of Server.Namespace that creates it
	// returns.
	ObserveNamespaceCreated ObservationKind = iota + 1
	// ObserveSocketConnected: the CONNECT ack of the socket is queued. Rooms has the rooms that
	// it is in. Nothing about the socket is reported before, so a client that the application
	// rejects is never reported.
	ObserveSocketConnected
	// ObserveSocketDisconnected: a connected socket has ended. Rooms has the rooms that it has
	// left with that, and Reason the reason of Namespace.OnDisconnect. OnDisconnect itself can
	// run later. It is the last observation of the socket.
	ObserveSocketDisconnected
	// ObserveRoomJoined and ObserveRoomLeft: the socket is in Room now and was not, or the other
	// way round. A call that changes several rooms gives one observation for each.
	ObserveRoomJoined
	ObserveRoomLeft
	// ObserveDataUpdated: SetData was called for a connected socket.
	ObserveDataUpdated
	// ObserveEventReceived: an EVENT of a connected socket has arrived. It is reported before
	// its handler can start, also when the event has no handler, and when the handler queue has
	// no place for it, which closes the session.
	ObserveEventReceived
	// ObserveEventSent: an EVENT was queued for a socket, once for each recipient of a
	// broadcast. A volatile one that was dropped is not reported. What was sent before the CONNECT
	// ack is reported with the ack, behind ObserveSocketConnected.
	ObserveEventSent
	// ObserveNamespaceRemoved: a namespace that a rule of Server.NamespaceFunc had created is no longer
	// registered, because it was idle. It has a watermark, comes after every observation of a socket of
	// the namespace and before the one that a new namespace of that name is created. The end of the server
	// removes none.
	ObserveNamespaceRemoved
)

// Observation is one change or event. Observers ignore kinds they do not know.
type Observation struct {
	Kind      ObservationKind
	Watermark Watermark // of a state change; zero for the two event kinds
	Time      time.Time
	Info      SocketInfo // only Namespace and Pattern are set for the two kinds of a namespace
	Socket    *Socket    // nil for these two
	// Rooms are the rooms of the socket when it connected or ended, in no particular order; owned
	// by the observer. They are not reported as joined or left.
	Rooms  []Room
	Room   Room   // of ObserveRoomJoined and ObserveRoomLeft
	Reason string // of ObserveSocketDisconnected
	// Packet is the EVENT of the two event kinds: Data is the argument array with the event
	// name first. It is borrowed and valid only during the call; the observer must not modify
	// it.
	Packet parser.Packet
}

// Observer receives observations. Notify is called synchronously with locks of the server
// held: it must not block, run application code or call a method of a Server, Namespace or
// Socket; Observation.Info has the ID. It is called concurrently; the calls for one socket are
// ordered. It must not panic or end its goroutine.
type Observer struct {
	Notify func(Observation)
	Events bool // also ObserveEventReceived and ObserveEventSent
}

// Observe registers o until stop is called. A state change that completes after Observe
// returned is observed. After stop returned no state change is delivered; an event call
// that is running may still end. stop is idempotent. Several observers can be registered, and
// each gets every observation.
//
// Observe returns an error matching ErrNamespaceClosed once Shutdown or Close has begun, and an
// error for a nil Notify; stop is nil then. An observer that is registered before sees the sockets
// end.
//
// Observe and stop wait for the running Notify calls, and every state change of the server
// waits meanwhile. Do not call them from Notify or while holding a lock that Notify takes:
// the server would stop.
func (s *Server) Observe(o Observer) (stop func(), err error) {
	if o.Notify == nil {
		return nil, errNilCallback
	}
	if s == nil || s.namespaces == nil {
		return nil, ErrNamespaceClosed
	}
	s.changes.boundary.Lock()
	defer s.changes.boundary.Unlock()
	if s.ending() {
		return nil, ErrNamespaceClosed
	}
	s.changes.add(&o)
	return sync.OnceFunc(func() {
		s.changes.boundary.Lock()
		defer s.changes.boundary.Unlock()
		s.changes.remove(&o)
	}), nil
}

// Snapshot is the state after every change up to Watermark and none after it.
type Snapshot struct {
	Watermark  Watermark
	Namespaces []NamespaceInfo  // all of them, sorted by name, with their full counts
	Sockets    []SocketSnapshot // connected sockets, up to the limit
}

// SocketSnapshot is a connected socket. Socket.Snapshot encodes its handshake and data; the
// data may be newer than the watermark, Rooms are those at it, in no particular order.
type SocketSnapshot struct {
	Info   SocketInfo
	Socket *Socket
	Rooms  []Room
}

// Snapshot returns at most limit connected sockets, those of include first, the others in no
// particular order. A limit below 1 is none. A socket of include that is not connected, or not one
// of this server, is left out. No connect, disconnect, room change or SetData of the server
// completes while it copies their rooms, and the time that takes grows with limit and the number
// of namespaces, not with the sockets of the server.
//
// Observing first and then dropping what has a watermark at or below that of the snapshot gives
// every later change exactly once.
//
// Like Observe it waits for the running Notify calls: do not call it from Notify or while
// holding a lock that Notify takes. The snapshot of a nil or zero Server is empty.
func (s *Server) Snapshot(limit int, include ...*Socket) Snapshot {
	if s == nil || s.namespaces == nil {
		return Snapshot{}
	}
	s.changes.boundary.Lock()
	defer s.changes.boundary.Unlock()
	registered := s.registered()
	infos, connected := describe(registered)
	chosen := make([]*Socket, 0, max(0, min(limit, connected)))
	included := make(map[*Socket]struct{}, len(include))
	for _, x := range include {
		if len(chosen) >= limit {
			break
		}
		if x == nil || x.nsp == nil || x.nsp.srv != s || !x.nsp.shows(x) {
			continue
		}
		if _, twice := included[x]; !twice {
			included[x] = struct{}{}
			chosen = append(chosen, x)
		}
	}
	for _, n := range registered {
		chosen = n.choose(chosen, limit, included)
	}
	sockets := make([]SocketSnapshot, len(chosen))
	for i, x := range chosen {
		sockets[i] = SocketSnapshot{Info: x.info(), Socket: x, Rooms: x.nsp.adapter.SocketRooms(x.id)}
	}
	return Snapshot{Watermark: Watermark(s.changes.position.Load()), Namespaces: infos, Sockets: sockets}
}

// NamespaceInfo describes a registered namespace. Sockets is the number of its connected
// sockets, read from a counter.
type NamespaceInfo struct {
	Name    string
	Sockets int
}

// Namespaces returns every registered namespace, sorted by name. It walks no sockets and delays
// no change of the server. A socket counts from its CONNECT ack until it ends. There is none for a
// nil or zero Server.
func (s *Server) Namespaces() []NamespaceInfo {
	if s == nil || s.namespaces == nil {
		return nil
	}
	infos, _ := describe(s.registered())
	return infos
}

// registered returns the registered namespaces, sorted by name.
func (s *Server) registered() []*Namespace {
	s.mu.Lock()
	registered := make([]*Namespace, 0, len(s.namespaces))
	for _, c := range s.namespaces {
		if c.nsp != nil && c.nsp.registered.Load() {
			registered = append(registered, c.nsp)
		}
	}
	s.mu.Unlock()
	slices.SortFunc(registered, func(a, b *Namespace) int { return cmp.Compare(a.name, b.name) })
	return registered
}

// describe returns the NamespaceInfo of each namespace and the number of all their sockets.
func describe(namespaces []*Namespace) (infos []NamespaceInfo, connected int) {
	infos = make([]NamespaceInfo, len(namespaces))
	for i, n := range namespaces {
		n.mu.RLock()
		infos[i] = NamespaceInfo{Name: n.name, Sockets: len(n.connected)}
		n.mu.RUnlock()
		connected += infos[i].Sockets
	}
	return infos, connected
}

// changes orders the changes of the observed state of a server, which is the set of namespaces,
// the connected sockets, their rooms and their data, and reports them.
//
// Each change holds boundary for reading until the observers have returned, and is counted in
// position; Server.Snapshot, Server.Observe and its stop hold it for writing. So a snapshot has the
// changes up to its watermark, and no observer is called for them after it. The changes of a socket
// also hold its lock, which is taken before, and so are ordered.
//
// Inside the boundary a change takes, one after another and never together, the locks of the
// adapter, those of an observer and that of a registry, Server.mu or Namespace.mu. It takes no
// other lock, not that of a session or of a second socket, and no goroutine that waits for the
// boundary holds one of the three. A change enters the boundary once.
type changes struct {
	boundary sync.RWMutex
	position atomic.Uint64
	// Both lists are replaced as a whole inside the boundary, and nil when empty. An event reads
	// its list outside the boundary.
	observers atomic.Pointer[[]*Observer]
	events    atomic.Pointer[[]*Observer] // those with Events
}

// add registers o. The boundary is held for writing, as for remove.
func (c *changes) add(o *Observer) {
	c.observers.Store(with(c.observers.Load(), o))
	if o.Events {
		c.events.Store(with(c.events.Load(), o))
	}
}

func (c *changes) remove(o *Observer) {
	c.observers.Store(without(c.observers.Load(), o))
	c.events.Store(without(c.events.Load(), o))
}

func with(list *[]*Observer, o *Observer) *[]*Observer {
	var longer []*Observer
	if list != nil {
		longer = slices.Clone(*list)
	}
	longer = append(longer, o)
	return &longer
}

func without(list *[]*Observer, o *Observer) *[]*Observer {
	if list == nil {
		return nil
	}
	shorter := slices.DeleteFunc(slices.Clone(*list), func(x *Observer) bool { return x == o })
	if len(shorter) == 0 {
		return nil
	}
	return &shorter
}

// observed reports whether a change has to be reported. The boundary is held.
func (c *changes) observed() bool { return c.observers.Load() != nil }

// report counts the change o and reports it. The boundary is held for reading.
func (c *changes) report(o Observation) {
	o.Watermark = Watermark(c.position.Add(1))
	observers := c.observers.Load()
	if observers == nil {
		return
	}
	o.Time = time.Now()
	rooms := o.Rooms
	for _, observer := range (*observers)[1:] { // each owns its Rooms
		o.Rooms = slices.Clone(rooms)
		observer.Notify(o)
	}
	o.Rooms = rooms
	(*observers)[0].Notify(o)
}

// changed reports o as a change of s, which is connected or has just ended. The lock of s and the
// boundary are held.
func (s *Socket) changed(o Observation) {
	o.Info, o.Socket = s.info(), s
	s.nsp.srv.changes.report(o)
}

// appear makes s, whose CONNECT ack is queued, a connected socket of its namespace. mu is held.
func (s *Socket) appear() {
	c := &s.nsp.srv.changes
	c.boundary.RLock()
	defer c.boundary.RUnlock()
	s.nsp.show(s)
	var rooms []Room
	if c.observed() {
		rooms = s.nsp.adapter.SocketRooms(s.id)
	}
	s.changed(Observation{Kind: ObserveSocketConnected, Rooms: rooms})
}

// withdraw removes s, which has ended and is in the adapter, from the namespace and from its rooms,
// which it keeps for LastRooms. mu is held.
func (s *Socket) withdraw() {
	c := &s.nsp.srv.changes
	c.boundary.RLock()
	defer c.boundary.RUnlock()
	s.lastRooms = s.nsp.adapter.SocketRooms(s.id)
	if s.lastRooms == nil {
		s.lastRooms = []Room{} // in none, not without an answer
	}
	s.nsp.adapter.DelAll(s.id)
	s.nsp.leave(s)
	if s.acked {
		var rooms []Room
		if c.observed() {
			rooms = slices.Clone(s.lastRooms) // an observer owns them
		}
		s.changed(Observation{Kind: ObserveSocketDisconnected, Rooms: rooms, Reason: s.reason})
	}
}

// moveRooms changes the rooms of s, which is in the adapter and has not ended. mu is held. The
// adapter does not tell what has changed, so the rooms before are compared, only for an observer.
func (s *Socket) moveRooms(join, leave []Room) {
	c, a := &s.nsp.srv.changes, s.nsp.adapter
	c.boundary.RLock()
	defer c.boundary.RUnlock()
	var in map[Room]struct{}
	watched := s.acked && c.observed()
	if watched {
		before := a.SocketRooms(s.id)
		in = make(map[Room]struct{}, len(before)+len(join))
		for _, r := range before {
			in[r] = struct{}{}
		}
	}
	if len(join) > 0 {
		a.AddAll(s.id, join)
	}
	for _, r := range leave {
		a.Del(s.id, r)
	}
	if !watched {
		c.position.Add(1)
		return
	}
	for _, r := range join {
		if _, ok := in[r]; !ok {
			in[r] = struct{}{}
			s.changed(Observation{Kind: ObserveRoomJoined, Room: r})
		}
	}
	for _, r := range leave {
		if _, ok := in[r]; ok {
			delete(in, r)
			s.changed(Observation{Kind: ObserveRoomLeft, Room: r})
		}
	}
}

// received reports the EVENT p of the client. mu is held, not the boundary, as in sent, so the
// events of s are reported between its connection and its end.
func (s *Socket) received(p parser.Packet) {
	if observers := s.nsp.srv.changes.events.Load(); observers != nil {
		s.reportEvent(*observers, ObserveEventReceived, p)
	}
}

// sent reports g, which has entered the queue of the session, when it is an EVENT. mu is held.
func (s *Socket) sent(g *group) {
	if g.args == 0 {
		return
	}
	if observers := s.nsp.srv.changes.events.Load(); observers != nil {
		s.reportEvent(*observers, ObserveEventSent, parser.Packet{
			Type: parser.Event, Namespace: s.nsp.name, ID: g.id,
			Data: g.text[len(g.text)-g.args:], Attachments: g.attachments,
		})
	}
}

func (s *Socket) reportEvent(observers []*Observer, kind ObservationKind, p parser.Packet) {
	o := Observation{Kind: kind, Time: time.Now(), Info: s.info(), Socket: s, Packet: p}
	for _, observer := range observers {
		observer.Notify(o)
	}
}
