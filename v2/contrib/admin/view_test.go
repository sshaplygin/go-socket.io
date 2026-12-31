package admin

import (
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// feed has a view without a server and names for its sockets.
type feed struct {
	*view
	names map[*socketio.Socket]string
	byID  map[string]*socketio.Socket
}

func newFeed(cfg Options) *feed {
	return &feed{
		view:  newView(cfg, func(sid string) string { return "transport of " + sid }),
		names: make(map[*socketio.Socket]string), byID: make(map[string]*socketio.Socket),
	}
}

// socket returns the socket called name, whose session is its first letter.
func (f *feed) socket(name string) (*socketio.Socket, socketio.SocketInfo) {
	s := f.byID[name]
	if s == nil {
		s = new(socketio.Socket)
		f.byID[name], f.names[s] = s, name
	}
	return s, socketio.SocketInfo{SID: name[:1], SocketID: name, Namespace: "/"}
}

const (
	connects    = socketio.ObserveSocketConnected
	disconnects = socketio.ObserveSocketDisconnected
	joins       = socketio.ObserveRoomJoined
	sends       = socketio.ObserveEventSent
)

func (f *feed) observe(kind socketio.ObservationKind, at socketio.Watermark, name string) {
	r := record{kind: kind, watermark: at}
	r.socket, r.info = f.socket(name)
	f.add(r)
}

// snapshot has the named sockets and others that it leaves out.
func (f *feed) snapshot(at socketio.Watermark, others int, names ...string) socketio.Snapshot {
	snap := socketio.Snapshot{Watermark: at, Namespaces: []socketio.NamespaceInfo{{Name: "/", Sockets: len(names) + others}}}
	for _, name := range names {
		s, info := f.socket(name)
		snap.Sockets = append(snap.Sockets, socketio.SocketSnapshot{Info: info, Socket: s})
	}
	return snap
}

// take takes the queued records and returns them as text.
func (f *feed) take(t *testing.T) []string {
	t.Helper()
	verbs := map[socketio.ObservationKind]string{connects: "+", disconnects: "-", joins: "join ", sends: "sent ", transportChanged: "transport "}
	var got []string
	for {
		r, _ := f.next()
		if r == nil {
			break
		}
		line := verbs[r.kind] + f.names[r.socket]
		if r.info.SocketID != f.names[r.socket] {
			t.Errorf("the record %s has the ID %q", line, r.info.SocketID)
		}
		if r.kind == connects || r.kind == transportChanged {
			line += " " + r.transport
		}
		got = append(got, line)
	}
	if f.bytes != 0 {
		t.Errorf("an empty queue has %d bytes", f.bytes)
	}
	return got
}

// shows compares the sockets of the view, in both of its indexes.
func (f *feed) shows(t *testing.T, want ...string) {
	t.Helper()
	bySession := make(map[string]int)
	for _, sockets := range f.sessions {
		for _, s := range sockets {
			bySession[f.names[s]]++
		}
	}
	got := make(map[string]int)
	for s := range f.sockets {
		got[f.names[s]]++
	}
	if names := slices.Sorted(maps.Keys(got)); !slices.Equal(names, want) || !reflect.DeepEqual(got, bySession) {
		t.Errorf("the view has %v, by session %v, want %v", names, bySession, want)
	}
	if len(f.sessions) > len(f.sockets) {
		t.Errorf("sessions without a socket: %v", f.sessions)
	}
}

// TestViewFollows has the records of a synchronization: which are kept is decided in their order.
func TestViewFollows(t *testing.T) {
	f := newFeed(Options{MaxSockets: 3, QueueRecords: 100, QueueBytes: 1 << 20})
	f.observe(connects, 1, "a1") // nothing is collected yet
	equal(t, f.take(t), nil)

	f.collect()
	f.observe(joins, 6, "a1") // in the snapshot
	f.observe(joins, 7, "a1")
	f.observe(sends, 0, "a1")
	f.observe(sends, 0, "gone")
	f.upgraded("a", "websocket")
	f.upgraded("x", "websocket")
	f.observe(connects, 8, "c1") // has the last place
	f.observe(connects, 9, "d1")
	f.observe(joins, 10, "d1")
	f.observe(disconnects, 11, "b1") // is in the snapshot, and frees its place
	f.observe(connects, 13, "e1")
	f.observe(joins, 12, "c1") // calls for different sockets can come out of order
	f.observe(disconnects, 14, "d1")
	f.observe(joins, 6, "gone")
	f.follow(f.snapshot(6, 0, "a1", "b1"))
	if !f.truncated {
		t.Error("the view is not truncated, and d1 found no place")
	}
	f.shows(t, "a1", "c1", "e1")
	equal(t, f.take(t), []string{
		"join a1", "sent a1", "transport a1 websocket", "+c1 transport of c", "-b1", "+e1 transport of e", "join c1",
	})

	// Live.
	f.observe(connects, 20, "f1")
	f.observe(sends, 0, "f1")
	f.observe(disconnects, 21, "a1")
	f.observe(joins, 22, "a1")
	f.observe(connects, 23, "c2")
	f.upgraded("c", "websocket")
	f.upgraded("a", "websocket")
	f.shows(t, "c1", "c2", "e1")
	equal(t, f.take(t), []string{"-a1", "+c2 transport of c", "transport c1 websocket", "transport c2 websocket"})
	for name, want := range map[string]bool{"c1": true, "a1": false, "f1": false} {
		if s, _ := f.socket(name); f.takes(s) != want {
			t.Errorf("takes(%s) = %v", name, !want)
		}
	}

	f.collect()
	f.follow(f.snapshot(30, 1, "a1"))
	if !f.truncated {
		t.Error("the view is not truncated, and the snapshot left a socket out")
	}
	f.collect()
	f.follow(f.snapshot(30, 0, "a1"))
	if f.truncated {
		t.Error("a complete view is truncated")
	}
}

// TestViewNamespaces: the creation and the removal of a namespace, which have no socket, change no view,
// neither during a synchronization nor after it.
func TestViewNamespaces(t *testing.T) {
	f := newFeed(Options{MaxSockets: 3, QueueRecords: 100, QueueBytes: 1 << 20})
	changes := func(at socketio.Watermark) {
		f.add(record{kind: socketio.ObserveNamespaceCreated, watermark: at, info: socketio.SocketInfo{Namespace: "/x"}})
		f.add(record{kind: socketio.ObserveNamespaceRemoved, watermark: at + 1, info: socketio.SocketInfo{Namespace: "/x"}})
	}
	f.collect()
	changes(1)
	f.observe(connects, 4, "b1")
	changes(5)
	f.follow(f.snapshot(3, 0, "a1"))
	f.shows(t, "a1", "b1")
	equal(t, f.take(t), []string{"+b1 transport of b"})
	changes(7)
	f.shows(t, "a1", "b1")
	equal(t, f.take(t), nil)
	if f.truncated {
		t.Error("the view is truncated")
	}
}

func TestViewExclude(t *testing.T) {
	f := newFeed(Options{MaxSockets: 10, QueueRecords: 100, QueueBytes: 1 << 20})
	f.collect()
	f.follow(f.snapshot(1, 0, "a1", "a2", "b1"))
	f.observe(joins, 2, "a1")
	f.observe(joins, 3, "a2")
	f.observe(disconnects, 4, "b1") // has left the view, and its record is there
	f.observe(joins, 5, "a1")
	a2, _ := f.socket("a2")
	b1, _ := f.socket("b1")
	f.exclude(nil)
	if f.truncated {
		t.Error("truncated without an excluded socket")
	}
	f.exclude(map[*socketio.Socket]bool{a2: true, b1: true})
	f.observe(joins, 6, "a2")
	f.shows(t, "a1")
	equal(t, f.take(t), []string{"join a1", "join a1"})
	if status := f.status(); status != (viewStatus{truncated: true, shown: 1}) {
		t.Errorf("status %+v", status)
	}
}

func TestViewOverflow(t *testing.T) {
	limits := Options{MaxSockets: 10, QueueRecords: 3, QueueBytes: 1 << 20}
	fill := func(t *testing.T, f *feed, n int) {
		t.Helper()
		for i := range n {
			f.observe(joins, socketio.Watermark(i+10), "a1")
		}
		if _, following := f.next(); following != (n > 0) {
			t.Errorf("following is %v", following)
		}
	}
	for name, start := range map[string]func(*feed){
		"collecting": func(f *feed) { f.collect() },
		"following":  func(f *feed) { f.collect(); f.follow(f.snapshot(1, 0, "a1")) },
	} {
		t.Run(name, func(t *testing.T) {
			f := newFeed(limits)
			start(f)
			for i := range 4 {
				f.observe(joins, socketio.Watermark(i+10), "a1")
				if dropped := f.status().dropped; dropped != 0 && i < 3 || i == 3 && dropped != 4 {
					t.Errorf("after %d records %d were dropped", i+1, dropped)
				}
			}
			f.observe(joins, 20, "a1") // is not collected and not counted
			f.upgraded("a", "websocket")
			f.follow(f.snapshot(1, 0, "a1")) // of the synchronization that has overflowed
			fill(t, f, 0)
			f.shows(t)
			if s, _ := f.socket("a1"); f.takes(s) {
				t.Error("a view that rests takes an event")
			}

			f.collect()
			f.follow(f.snapshot(20, 0, "a1"))
			fill(t, f, 3)
			if dropped := f.status().dropped; dropped != 4 {
				t.Errorf("%d dropped", dropped)
			}
		})
	}

	t.Run("upgrade", func(t *testing.T) { // one hook gives a record for each socket of the session
		f := newFeed(limits)
		f.collect()
		f.follow(f.snapshot(1, 0, "a1", "a2", "a3", "a4", "a5"))
		f.upgraded("a", "websocket")
		fill(t, f, 0)
		if dropped := f.status().dropped; dropped != 4 {
			t.Errorf("%d dropped", dropped)
		}
	})

	t.Run("bytes", func(t *testing.T) {
		data := `["event","` + strings.Repeat("x", 100) + `"]`
		size := recordBytes + len(data) + 3
		f := newFeed(Options{MaxSockets: 10, QueueRecords: 100, QueueBytes: 2 * size})
		f.collect()
		send := func() {
			r := record{kind: sends, event: copyEvent(parser.Packet{Data: []byte(data), Attachments: [][]byte{{1, 2, 3}}}, 1000)}
			r.socket, r.info = f.socket("a1")
			f.add(r)
		}
		send()
		send()
		if dropped := f.status().dropped; dropped != 0 || f.bytes != 2*size {
			t.Errorf("%d dropped, %d bytes", dropped, f.bytes)
		}
		send()
		if dropped := f.status().dropped; dropped != 3 || f.bytes != 0 {
			t.Errorf("%d dropped, %d bytes", dropped, f.bytes)
		}
	})
	for want, r := range map[int]record{
		recordBytes + 3: {room: "red"},
		recordBytes + 7: {rooms: []socketio.Room{"red", "blue"}},
	} {
		if got := r.size(); got != want {
			t.Errorf("a record has %d bytes, want %d", got, want)
		}
	}
}

// TestEventCopies has three views, one of which does not have the socket of an event.
func TestEventCopies(t *testing.T) {
	cfg := Options{Namespace: "/admin", MaxSockets: 10, QueueRecords: 10, QueueBytes: 1 << 20}
	a := &Admin{cfg: cfg, redact: redactor{maxPayload: 1000}}
	first, second, other := newFeed(cfg), newFeed(cfg), newFeed(cfg)
	a.views.Store(&[]*view{other.view, first.view, second.view})
	socket, info := first.socket("a1")
	second.byID, second.names = first.byID, first.names
	for f, name := range map[*feed]string{first: "a1", second: "a1", other: "b1"} {
		f.collect()
		f.follow(f.snapshot(1, 0, name))
	}
	data := []byte(`["note",1]`)
	o := socketio.Observation{Kind: sends, Info: info, Socket: socket, Packet: parser.Packet{Type: parser.Event, Data: data}}
	a.observe(o)
	x, _ := first.next()
	y, _ := second.next()
	if z, _ := other.next(); x == nil || y == nil || z != nil {
		t.Fatalf("records %v, %v and %v", x, y, z)
	}
	if string(x.event.packet.Data) != string(data) || &x.event.packet.Data[0] != &y.event.packet.Data[0] || &x.event.packet.Data[0] == &data[0] {
		t.Error("the event was not copied once for both queues")
	}
	o.Socket, o.Info = first.socket("c1")
	if n := testing.AllocsPerRun(100, func() { a.observe(o) }); n != 0 {
		t.Errorf("an event of no view takes %v allocations", n)
	}

	// An event of the admin namespace would cause the next one, also while the view is not known.
	first.collect()
	o.Info.Namespace = cfg.Namespace
	for _, kind := range []socketio.ObservationKind{sends, socketio.ObserveEventReceived, socketio.ObserveDataUpdated} {
		o.Kind = kind
		a.observe(o)
	}
	equal(t, first.take(t), nil)
}

func TestViewTicks(t *testing.T) {
	v := newView(Options{}, nil)
	if _, due := v.takeTick(); due {
		t.Error("a tick is due")
	}
	counts := func(from, n int) (list []aggregated) {
		for i := range n {
			list = append(list, aggregated{Type: strconv.Itoa(from + i)})
		}
		return list
	}
	first := counts(0, 2)
	v.tick(first)
	v.tick([]aggregated{})
	v.tick(counts(2, 1))
	if got, due := v.takeTick(); !due || fmt.Sprint(got) != fmt.Sprint(counts(0, 3)) || len(first) != 2 {
		t.Errorf("counts %v, due %v", got, due)
	}
	v.tick(nil)
	if got, due := v.takeTick(); !due || got == nil || len(got) != 0 {
		t.Errorf("counts %#v, due %v", got, due)
	}
	v.tick(counts(0, maxCounts))
	v.tick(counts(maxCounts, 5))
	if got, _ := v.takeTick(); fmt.Sprint(got) != fmt.Sprint(counts(5, maxCounts)) {
		t.Errorf("%d counts from %v on", len(got), got[0])
	}
}
