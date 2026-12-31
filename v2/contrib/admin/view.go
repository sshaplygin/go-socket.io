package admin

import (
	"slices"
	"sync"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
)

// record is one observation in the queue of a view.
type record struct {
	kind      socketio.ObservationKind // or transportChanged
	watermark socketio.Watermark       // 0 for the event kinds and transportChanged
	at        time.Time
	info      socketio.SocketInfo // only SID for a transportChanged that is collected
	socket    *socketio.Socket    // nil for a transportChanged that is collected
	rooms     []socketio.Room     // shared by the queues: nobody writes to it
	room      socketio.Room
	reason    string
	transport string    // of the session, for a connection and transportChanged
	event     eventCopy // shared by the queues, as its bytes
}

// transportChanged is the kind of a record that comes from an Engine.IO hook and not from the
// observer of the server, whose kinds begin at 1.
const transportChanged socketio.ObservationKind = 0

// recordBytes is what a record counts in Options.QueueBytes besides its names and arguments.
const recordBytes = 256

func (r record) size() int {
	n := recordBytes + len(r.room) + r.event.size()
	for _, room := range r.rooms {
		n += len(room)
	}
	return n
}

// phase tells what a view does with an observation.
type phase int

const (
	resting    phase = iota // before a synchronization, and from an overflow to the next one
	collecting              // it takes every observation: its sockets are not known yet
	following               // it takes what concerns its sockets
)

// view is the set of sockets that the UI of one development client knows, and the bounded queue of
// what happens to them (docs/ADMIN_UI.md, Buffering and overflow). The observer of the server and
// the Engine.IO hooks add records, under locks of the server; one goroutine, the worker of the
// client, takes them.
//
// Whether a socket is in the view is decided once for each record, in the order of the queue. A
// disconnection is kept and frees the place of its socket.
type view struct {
	maxSockets, maxRecords, maxBytes int

	transport func(sid string) string // of an open session; it is called with mu held
	wake      chan struct{}           // holds a token when the worker has to look again

	mu       sync.Mutex // held for a few instructions; only the lock of transport is taken under it
	phase    phase
	sockets  map[*socketio.Socket]socketio.SocketInfo
	sessions map[string][]*socketio.Socket // the same sockets, by the ID of their session
	// truncated tells that a connected socket was left out since the last snapshot.
	truncated bool
	records   []record
	bytes     int // of records
	dropped   int // records since the connection of the client
	// overflowed is the time of the last overflow.
	overflowed time.Time

	ticked bool         // a server_stats is due
	counts []aggregated // for it
}

func newView(cfg Options, transport func(sid string) string) *view {
	return &view{
		maxSockets: cfg.MaxSockets, maxRecords: cfg.QueueRecords, maxBytes: cfg.QueueBytes,
		transport: transport, wake: make(chan struct{}, 1),
	}
}

func (v *view) signal() {
	select {
	case v.wake <- struct{}{}:
	default:
	}
}

// takes reports whether add would take a record of s now.
func (v *view) takes(s *socketio.Socket) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.phase == collecting || v.phase == following && v.has(s)
}

func (v *view) has(s *socketio.Socket) bool {
	_, ok := v.sockets[s]
	return ok
}

// add queues an observation of the server when it concerns the view.
func (v *view) add(r record) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.phase == resting || v.phase == following && !v.admit(r) {
		return
	}
	if r.kind == socketio.ObserveSocketConnected {
		// Under mu: an upgrade that this does not see yet finds the socket in the view.
		r.transport = v.transport(r.info.SID)
	}
	v.push(r)
}

// upgraded queues the new transport of a session for each of its sockets in the view. The hook has
// stored it before.
func (v *view) upgraded(sid, transport string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	r := record{kind: transportChanged, info: socketio.SocketInfo{SID: sid}, transport: transport}
	switch v.phase {
	case collecting:
		v.push(r)
	case following:
		v.expand(r)
	}
}

// expand queues r, a transportChanged, for each socket of its session. mu is held.
func (v *view) expand(r record) {
	for _, s := range v.sessions[r.info.SID] {
		if v.phase != following { // an overflow
			return
		}
		r.socket, r.info = s, v.sockets[s]
		v.push(r)
	}
}

// admit reports whether r concerns a socket of the view. A connection adds its socket while there
// is room, and a disconnection removes it. mu is held.
func (v *view) admit(r record) bool {
	switch r.kind {
	case socketio.ObserveSocketConnected:
		if len(v.sockets) >= v.maxSockets {
			if !v.truncated {
				v.truncated = true
				v.signal()
			}
			return false
		}
		v.enter(r.info, r.socket)
		return true
	case socketio.ObserveSocketDisconnected:
		if !v.has(r.socket) {
			return false
		}
		v.leave(r.socket)
		return true
	}
	return v.has(r.socket)
}

func (v *view) enter(info socketio.SocketInfo, s *socketio.Socket) {
	v.sockets[s] = info
	v.sessions[info.SID] = append(v.sessions[info.SID], s)
}

func (v *view) leave(s *socketio.Socket) {
	sid := v.sockets[s].SID
	delete(v.sockets, s)
	rest := slices.DeleteFunc(v.sessions[sid], func(x *socketio.Socket) bool { return x == s })
	if v.sessions[sid] = rest; len(rest) == 0 {
		delete(v.sessions, sid)
	}
}

// push queues r. When the queue has no room for it, both are dropped and the view rests until the
// worker synchronizes it again. mu is held.
func (v *view) push(r record) {
	if v.phase == resting {
		return
	}
	n := r.size()
	if len(v.records) >= v.maxRecords || n > v.maxBytes-v.bytes {
		v.dropped += len(v.records) + 1
		v.overflowed = time.Now()
		v.rest()
		v.signal()
		return
	}
	v.records = append(v.records, r)
	v.bytes += n
	if len(v.records) == 1 {
		v.signal()
	}
}

// rest forgets the queue and the sockets. mu is held.
func (v *view) rest() {
	v.phase, v.records, v.bytes, v.sockets, v.sessions = resting, nil, 0, nil, nil
}

// collect begins a synchronization. A snapshot that is taken after it returned has every change
// that the queue misses.
func (v *view) collect() {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.rest()
	v.phase = collecting
	v.sockets = make(map[*socketio.Socket]socketio.SocketInfo)
	v.sessions = make(map[string][]*socketio.Socket)
	v.truncated = false
}

// follow makes the sockets of snap the view and drops what the queue has collected about others or
// what snap has already. It does nothing after an overflow.
func (v *view) follow(snap socketio.Snapshot) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.phase != collecting {
		return
	}
	v.phase = following
	for _, s := range snap.Sockets {
		v.enter(s.Info, s.Socket)
	}
	v.truncated = connectedSockets(snap.Namespaces) > len(snap.Sockets)
	collected := v.records
	v.records, v.bytes = nil, 0
	for _, r := range collected {
		switch {
		case r.kind == transportChanged:
			v.expand(r)
		case r.watermark != 0 && r.watermark <= snap.Watermark:
		case v.admit(r):
			v.push(r)
		}
		if v.phase != following {
			return
		}
	}
}

// exclude removes sockets that the UI does not get from the view, and with them their records,
// among which their disconnection can be already.
func (v *view) exclude(sockets map[*socketio.Socket]bool) {
	if len(sockets) == 0 {
		return
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.phase != following {
		return
	}
	v.truncated = true
	for s := range sockets {
		if v.has(s) {
			v.leave(s)
		}
	}
	v.records = slices.DeleteFunc(v.records, func(r record) bool {
		if sockets[r.socket] {
			v.bytes -= r.size()
			return true
		}
		return false
	})
}

// next takes the first record. It returns nil when there is none, and following false after an
// overflow.
func (v *view) next() (r *record, isFollowing bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if len(v.records) == 0 {
		return nil, v.phase == following
	}
	first := v.records[0]
	v.records[0] = record{} // the array stays
	v.records = v.records[1:]
	v.bytes -= first.size()
	return &first, true
}

// viewStatus is what the UI and the log are told about a view.
type viewStatus struct {
	stale, truncated bool
	shown, dropped   int
	overflowed       time.Time
}

func (v *view) status() viewStatus {
	v.mu.Lock()
	defer v.mu.Unlock()
	return viewStatus{
		stale: v.phase == resting, truncated: v.truncated,
		shown: len(v.sockets), dropped: v.dropped, overflowed: v.overflowed,
	}
}

// drop counts a record that the worker has taken and cannot send.
func (v *view) drop() {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.dropped++
}

// maxCounts bounds the counts that wait for the worker while the client takes no message. A second
// has about five.
const maxCounts = 500

// tick makes a server_stats with counts due. Several that the worker has not sent become one; past
// maxCounts the oldest counts are lost.
func (v *view) tick(counts []aggregated) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.ticked = true
	v.counts = append(v.counts, counts...)
	v.counts = v.counts[max(0, len(v.counts)-maxCounts):]
	v.signal()
}

// takeTick returns the counts of the server_stats that is due.
func (v *view) takeTick() (counts []aggregated, due bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	counts, due = v.counts, v.ticked
	v.counts, v.ticked = nil, false
	if counts == nil {
		counts = []aggregated{}
	}
	return counts, due
}

func connectedSockets(namespaces []socketio.NamespaceInfo) (n int) {
	for _, nsp := range namespaces {
		n += nsp.Sockets
	}
	return n
}
