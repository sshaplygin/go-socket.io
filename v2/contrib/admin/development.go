package admin

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// attach registers v for what happens on the server, and the observer of the server when v is the
// first view. The worker holds no lock.
func (a *Admin) attach(v *view) error {
	a.observing.Lock()
	defer a.observing.Unlock()
	var list []*view
	if old := a.views.Load(); old != nil {
		list = slices.Clone(*old)
	}
	list = append(list, v)
	a.views.Store(&list)
	if len(list) > 1 {
		return nil
	}
	stop, err := a.server().Observe(socketio.Observer{Notify: a.observe, Events: true})
	if err != nil {
		a.views.Store(nil)
		return err
	}
	a.unobserve = stop
	return nil
}

// detach is the end of attach, also of one that failed.
func (a *Admin) detach(v *view) {
	a.observing.Lock()
	defer a.observing.Unlock()
	old := a.views.Load()
	if old == nil || !slices.Contains(*old, v) {
		return
	}
	list := slices.DeleteFunc(slices.Clone(*old), func(x *view) bool { return x == v })
	if len(list) > 0 {
		a.views.Store(&list)
		return
	}
	a.views.Store(nil)
	a.unobserve()
}

// observe is the observer of the server. It runs under locks of the server, so it only takes the
// locks of the views, one after another. Whatever the views share of o is not written to.
func (a *Admin) observe(o socketio.Observation) {
	views := a.views.Load()
	if views == nil {
		return
	}
	r := record{
		kind: o.Kind, watermark: o.Watermark, at: o.Time, info: o.Info, socket: o.Socket,
		rooms: o.Rooms, room: o.Room, reason: o.Reason,
	}
	switch o.Kind {
	case socketio.ObserveSocketConnected, socketio.ObserveSocketDisconnected, socketio.ObserveRoomJoined, socketio.ObserveRoomLeft:
	case socketio.ObserveDataUpdated:
		if o.Info.Namespace == a.cfg.Namespace { // the UI gets other data of an admin client
			return
		}
	case socketio.ObserveEventReceived, socketio.ObserveEventSent:
		// Reporting an event to an admin client is an event of this namespace.
		if o.Info.Namespace == a.cfg.Namespace ||
			!slices.ContainsFunc(*views, func(v *view) bool { return v.takes(o.Socket) }) {
			return
		}
		r.event = copyEvent(o.Packet, a.redact.maxPayload)
	default:
		return
	}
	for _, v := range *views {
		v.add(r)
	}
}

// upgraded is called by the UpgradeEnd hook when the transport of a session has changed.
func (a *Admin) upgraded(sid, transport string) {
	if views := a.views.Load(); views != nil {
		for _, v := range *views {
			v.upgraded(sid, transport)
		}
	}
}

// The values of state in adminView.
const (
	stateComplete  = "complete"
	stateTruncated = "truncated"
	stateStale     = "stale"
)

// adminView is what the data of the own socket of an admin client tells about its view.
type adminView struct {
	State     string `json:"state"`
	Shown     int    `json:"shown"`
	Connected int    `json:"connected"`
	Dropped   int    `json:"dropped"`
}

// data returns v as the data of a socket.
func (v adminView) data() json.RawMessage {
	b, _ := json.Marshal(struct {
		AdminView adminView `json:"adminView"`
	}{v})
	return b
}

// The time from an overflow to the next synchronization: firstWait, doubled by each further overflow
// up to maxWait. An overflow that comes maxWait or more after a synchronization was completed is a
// first one again.
const (
	firstWait = time.Second
	maxWait   = time.Minute
)

// worker sends one development client everything after config. Only its goroutine uses the fields.
type worker struct {
	a    *Admin
	s    *socketio.Socket
	ctx  context.Context // that of s
	view *view

	sent   adminView // what the UI has got last
	warned bool      // that the view is truncated

	waited    time.Duration // after the last overflow, 0 before the first
	completed time.Time     // the last synchronization
	dropped   int           // the records that the log has

	groups, bytes int // sent since the last Flush
}

// run is the goroutine of w, which ends with the socket.
func (w *worker) run() {
	defer w.a.leaving.Done()
	returned := false
	defer func() {
		if !returned { // the application has ended the goroutine: nothing would come any more
			_ = w.s.Disconnect()
		}
	}()
	defer w.a.detach(w.view)
	w.work()
	returned = true
}

// work returns when the socket has ended or the server is shutting down, which ends it.
func (w *worker) work() {
	if w.s.Flush(w.ctx) != nil { // the CONNECT packet: the socket is in every snapshot from here on
		return
	}
	w.view.collect()
	if w.a.attach(w.view) != nil {
		return
	}
	for w.synchronize() == nil && w.follow() == nil && w.wait() == nil {
		w.view.collect()
	}
}

// synchronize takes a snapshot, makes its sockets the view and sends them. The view collects.
func (w *worker) synchronize() error {
	snap := w.a.server().Snapshot(w.a.cfg.MaxSockets, w.s)
	if len(snap.Sockets) == 0 || snap.Sockets[0].Socket != w.s {
		return socketio.ErrSocketClosed
	}
	w.view.follow(snap)
	list, excluded := w.allSockets(snap)
	w.view.exclude(excluded)
	if err := w.send("all_sockets", parser.Arguments{Values: []json.RawMessage{list}}); err != nil {
		return err
	}
	w.warn()
	if err := w.sendStats([]aggregated{}); err != nil {
		return err
	}
	w.completed = time.Now()
	return nil
}

// allSockets returns the argument of all_sockets, which has the own socket, and the sockets of
// snap that do not fit in it. It encodes one socket at a time.
func (w *worker) allSockets(snap socketio.Snapshot) (list json.RawMessage, excluded map[*socketio.Socket]bool) {
	state := adminView{State: stateComplete, Connected: connectedSockets(snap.Namespaces)}
	state.Dropped = w.view.status().dropped

	// The place of the own socket is kept for the longest numbers, which come last.
	own := w.a.socketRecord(snap.Sockets[0].Info, snap.Sockets[0].Socket, snap.Sockets[0].Rooms, w.a.transport(snap.Sockets[0].Info.SID))
	longest := state
	longest.State, longest.Shown = stateTruncated, state.Connected
	own.Data = longest.data()
	own = own.reduce(w.a.maxRecord, true)
	left := w.a.maxMessage - len(`["all_sockets",[]]`) - len(own.encode())

	excluded = make(map[*socketio.Socket]bool)
	var others []json.RawMessage
	for _, x := range snap.Sockets[1:] {
		if w.ctx.Err() != nil { // the client has gone, and sending fails
			break
		}
		text, ok := w.a.socketRecord(x.Info, x.Socket, x.Rooms, w.a.transport(x.Info.SID)).fit(w.a.maxRecord, false)
		if !ok || len(text)+1 > left {
			excluded[x.Socket] = true
			continue
		}
		left -= len(text) + 1
		others = append(others, text)
	}
	if state.Shown = 1 + len(others); state.Shown < state.Connected {
		state.State = stateTruncated
	}
	w.sent = state
	own.Data = state.data()
	list = append(json.RawMessage{'['}, own.encode()...)
	for _, text := range others {
		list = append(append(list, ','), text...)
	}
	return append(list, ']'), excluded
}

// socketRecord returns the record of s with the rooms of a snapshot or an observation. It runs code
// of the application. An admin client gets no data of the others.
func (a *Admin) socketRecord(info socketio.SocketInfo, s *socketio.Socket, rooms []socketio.Room, transport string) socketRecord {
	remote := s.Snapshot()
	remote.Rooms = rooms
	if info.Namespace == a.cfg.Namespace {
		remote.Data = nil
	}
	return a.redact.socket(info, remote, transport)
}

// transport returns the transport of an open session, and polling for one that is gone.
func (a *Admin) transport(sid string) string { return a.counts.transport(sid) }

// follow sends the records of the view, a change of its state and the statistics, until the queue
// has overflowed.
func (w *worker) follow() error {
	for {
		if w.ctx.Err() != nil { // records can wait whose functions of the application are not called any more
			return socketio.ErrSocketClosed
		}
		if err := w.tick(); err != nil {
			return err
		}
		r, following := w.view.next()
		if !following {
			return nil
		}
		if w.view.status().truncated && w.sent.State != stateTruncated {
			if err := w.sendState(); err != nil {
				return err
			}
			w.warn()
		}
		if r != nil {
			if err := w.deliver(*r); err != nil {
				return err
			}
			continue
		}
		select {
		case <-w.view.wake:
		case <-w.ctx.Done():
			return socketio.ErrSocketClosed
		}
	}
}

// wait marks the view as stale and returns when it is time for the next synchronization.
func (w *worker) wait() error {
	if err := w.sendState(); err != nil {
		return err
	}
	status := w.view.status()
	delay := w.delay(status.overflowed)
	w.a.namespace().Logger().WarnContext(w.ctx, "admin: queue overflow",
		"sid", w.ctx.Value(sidKey{}), "dropped", status.dropped-w.dropped, "delay", delay)
	w.dropped = status.dropped
	timer := time.NewTimer(delay)
	defer timer.Stop()
	for {
		select {
		case <-timer.C:
			return nil
		case <-w.view.wake:
			if err := w.tick(); err != nil {
				return err
			}
		case <-w.ctx.Done():
			return socketio.ErrSocketClosed
		}
	}
}

// delay returns the time to wait after an overflow at the given time. That is before w.completed for
// an overflow during the synchronization.
func (w *worker) delay(overflowed time.Time) time.Duration {
	if w.waited == 0 || overflowed.Sub(w.completed) >= maxWait {
		w.waited = firstWait
	} else {
		w.waited = min(2*w.waited, maxWait)
	}
	return w.waited
}

// warn writes the record of a truncated view, once.
func (w *worker) warn() {
	if w.sent.State != stateTruncated || w.warned {
		return
	}
	w.warned = true
	w.a.namespace().Logger().WarnContext(w.ctx, "admin: view truncated",
		"sid", w.ctx.Value(sidKey{}), "shown", w.sent.Shown, "connected", w.sent.Connected)
}

// tick sends the server_stats that is due, and before it the numbers of adminView that have
// changed.
func (w *worker) tick() error {
	counts, due := w.view.takeTick()
	if !due {
		return nil
	}
	if err := w.sendState(); err != nil {
		return err
	}
	return w.sendStats(counts)
}

func (w *worker) sendStats(counts []aggregated) error {
	text, err := json.Marshal(w.a.stats(counts))
	if err != nil {
		return err
	}
	return w.send("server_stats", parser.Arguments{Values: []json.RawMessage{text}})
}

// sendState sends adminView when something of it has changed. A stale view keeps the number
// that was sent last, which the sockets that the UI still lists can differ from. The caller is not in a synchronization.
func (w *worker) sendState() error {
	status := w.view.status()
	now := adminView{
		State: stateComplete, Shown: status.shown, Dropped: status.dropped,
		Connected: connectedSockets(w.a.server().Namespaces()),
	}
	switch {
	case status.stale:
		now.State, now.Shown = stateStale, w.sent.Shown
	case status.truncated:
		now.State = stateTruncated
	}
	if now == w.sent {
		return nil
	}
	w.sent = now
	return w.update(string(w.s.ID()), w.a.cfg.Namespace, "data", now.data())
}

// update sends a socket_updated with one member.
func (w *worker) update(id, namespace, member string, value json.RawMessage) error {
	text := append(json.RawMessage(`{"id":`), quote(id)...)
	text = append(append(text, `,"nsp":`...), quote(namespace)...)
	text = append(append(append(text, `,"`+member+`":`...), value...), '}')
	return w.send("socket_updated", parser.Arguments{Values: []json.RawMessage{text}})
}

// deliver sends what r tells, in the order of docs/ADMIN_UI.md, Order.
func (w *worker) deliver(r record) error {
	id, nsp, at := quote(r.info.SocketID), quote(r.info.Namespace), quote(timeText(r.at))
	room := func(event string, room socketio.Room) error {
		return w.send(event, parser.Arguments{Values: []json.RawMessage{nsp, quote(string(room)), id, at}})
	}
	switch r.kind {
	case socketio.ObserveSocketConnected:
		text, ok := w.a.socketRecord(r.info, r.socket, r.rooms, r.transport).fit(w.a.maxRecord, false)
		if !ok {
			w.view.exclude(map[*socketio.Socket]bool{r.socket: true})
			return nil
		}
		for _, x := range r.rooms {
			if err := room("room_joined", x); err != nil {
				return err
			}
		}
		return w.send("socket_connected", parser.Arguments{Values: []json.RawMessage{text, at}})
	case socketio.ObserveSocketDisconnected:
		if err := w.send("socket_disconnected", parser.Arguments{Values: []json.RawMessage{nsp, id, quote(r.reason), at}}); err != nil {
			return err
		}
		for _, x := range r.rooms {
			if err := room("room_left", x); err != nil {
				return err
			}
		}
		return nil
	case socketio.ObserveRoomJoined:
		return room("room_joined", r.room)
	case socketio.ObserveRoomLeft:
		return room("room_left", r.room)
	case socketio.ObserveDataUpdated:
		data := w.a.redact.socketData(r.info.Namespace, r.socket.Snapshot().Data)
		if len(data) > w.a.maxRecord { // as in the record of a socket
			data = emptyObject
		}
		return w.update(r.info.SocketID, r.info.Namespace, "data", data)
	case transportChanged:
		return w.update(r.info.SocketID, r.info.Namespace, "transport", quote(r.transport))
	case socketio.ObserveEventReceived:
		return w.send("event_received", w.a.redact.event(r.info, r.event, r.at))
	case socketio.ObserveEventSent:
		return w.send("event_sent", w.a.redact.event(r.info, r.event, r.at))
	}
	return nil
}

// send queues one event for the client. At most half of the outbound budgets of its session is
// used: before more the worker waits until all is written, so that a slow client fills the queue of
// its view, and not that of the session, which would close. An event that is too large for a
// message, with a long room for example, is dropped and counted.
func (w *worker) send(name string, args parser.Arguments) error {
	p, err := parser.EventPacket(w.a.cfg.Namespace, nil, name, args)
	if err != nil { // all values were encoded or validated
		w.view.drop()
		return nil
	}
	size := payloadSize(p.Attachments, p.Data) + len(p.Namespace) + envelopeBytes
	if w.groups >= w.a.limits.OutboundQueueGroups/2 || size > w.a.limits.OutboundQueueBytes/2-w.bytes {
		if err := w.s.Flush(w.ctx); err != nil {
			return err
		}
		w.groups, w.bytes = 0, 0
	}
	switch err = w.s.SendPacket(w.ctx, p); {
	case err == nil:
		w.groups++
		w.bytes += size
	case errors.Is(err, socketio.ErrMessageTooLarge), errors.Is(err, socketio.ErrTooManyAttachments), errors.Is(err, parser.ErrInvalid):
		w.view.drop()
		return nil
	}
	return err
}
