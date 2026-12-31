package socketio

import (
	"context"
	"errors"

	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// localSockets is the LocalSockets of a namespace.
type localSockets struct{ n *Namespace }

// groupSender is what the memory adapter uses in place of Deliver, so that a broadcast is
// encoded once and its recipients share the bytes, which nobody writes to.
type groupSender interface {
	encodeEvent(parser.Packet) (group, error)
	// deliver returns the results of DeliverVolatile. name is that of the event.
	deliver(ctx context.Context, sid SocketID, name string, g group) (queued bool, err error)
}

var (
	_ LocalSockets      = localSockets{}
	_ VolatileDeliverer = localSockets{}
	_ groupSender       = localSockets{}
)

func (l localSockets) Deliver(ctx context.Context, sid SocketID, pkt parser.Packet) error {
	_, err := l.n.socket(sid).deliver(ctx, eventName(pkt.Data), pkt, false)
	return err
}

func (l localSockets) DeliverVolatile(ctx context.Context, sid SocketID, pkt parser.Packet) (queued bool, err error) {
	return l.n.socket(sid).deliver(ctx, eventName(pkt.Data), pkt, true)
}

func (l localSockets) encodeEvent(pkt parser.Packet) (group, error) { return l.n.encodeEvent(pkt) }

func (l localSockets) deliver(ctx context.Context, sid SocketID, name string, g group) (queued bool, err error) {
	s := l.n.socket(sid)
	if s == nil {
		return false, ErrSocketClosed
	}
	return s.send(ctx, name, g)
}

// Snapshot takes what it needs under the lock of the socket and encodes it afterwards: the
// encoding of the data is code of the application.
func (l localSockets) Snapshot(sid SocketID) (RemoteSocket, bool) {
	s := l.n.socket(sid)
	if s == nil {
		return RemoteSocket{}, false
	}
	rooms, data, present := s.membership()
	if !present {
		return RemoteSocket{}, false
	}
	return s.remoteSocket(rooms, data), true
}

// membership returns the rooms and the data of s. present is false, and there are no rooms, before
// every middleware has accepted s and once it has ended.
func (s *Socket) membership() (rooms []Room, data *storedData, present bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.joined && !s.ended {
		rooms, present = s.nsp.adapter.SocketRooms(s.id), true
	}
	return rooms, s.data, present
}

// remoteSocket encodes s. The caller holds no lock.
func (s *Socket) remoteSocket(rooms []Room, data *storedData) RemoteSocket {
	return RemoteSocket{ID: s.id, Rooms: rooms, Handshake: s.remote.of(s), Data: s.remoteData(data)}
}

// Snapshot encodes the handshake and the current data as LocalSockets.Snapshot does: Handshake has
// passed through RedactHandshake, and Data is nil without data and for a value that has no
// encoding. It works after the socket has ended too, with no rooms, and before every middleware has
// accepted it. It calls the MarshalJSON method of the data (SetData), so the caller holds no lock
// that this one needs. The snapshot of a nil or zero Socket is empty.
func (s *Socket) Snapshot() RemoteSocket {
	if s == nil || s.ses == nil {
		return RemoteSocket{}
	}
	rooms, data, _ := s.membership()
	return s.remoteSocket(rooms, data)
}

// socket returns the socket called sid that the middleware has accepted and that has not
// ended, or nil.
func (n *Namespace) socket(sid SocketID) *Socket {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.sockets[sid]
}

// enter makes s known to LocalSockets. The lock of s is held, so nobody sees it before it is
// in the adapter.
func (n *Namespace) enter(s *Socket) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.sockets[s.id] = s
}

// show adds s to the connected sockets.
func (n *Namespace) show(s *Socket) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.connected = append(n.connected, s)
	s.place = len(n.connected)
}

// shows reports whether s is connected.
func (n *Namespace) shows(s *Socket) bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return s.place > 0
}

// choose appends connected sockets that are not in included to chosen, until it has limit.
func (n *Namespace) choose(chosen []*Socket, limit int, included map[*Socket]struct{}) []*Socket {
	n.mu.RLock()
	defer n.mu.RUnlock()
	for _, s := range n.connected {
		if len(chosen) >= limit {
			break
		}
		if _, ok := included[s]; !ok {
			chosen = append(chosen, s)
		}
	}
	return chosen
}

// leave is the inverse of enter and show.
func (n *Namespace) leave(s *Socket) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.sockets, s.id)
	if s.place == 0 {
		return
	}
	last := len(n.connected) - 1
	n.connected[s.place-1] = n.connected[last]
	n.connected[s.place-1].place = s.place
	n.connected[last] = nil
	n.connected = n.connected[:last]
	s.place = 0
}

// encodeEvent encodes an EVENT without an acknowledgement ID for this namespace.
func (n *Namespace) encodeEvent(p parser.Packet) (group, error) {
	if p.Type != parser.Event || p.ID != nil {
		return group{}, parser.ErrInvalid
	}
	p.Namespace = n.name
	return n.encode(p)
}

// encode encodes the EVENT p.
func (n *Namespace) encode(p parser.Packet) (group, error) {
	g, err := n.srv.encode(p)
	g.args, g.id = len(p.Data), p.ID
	return g, err
}

// encodeRequest is encodeEvent for a request with the acknowledgement ID id.
func (n *Namespace) encodeRequest(p parser.Packet, id uint64) (group, error) {
	if p.Type != parser.Event || p.ID != nil {
		return group{}, parser.ErrInvalid
	}
	p.Namespace, p.ID = n.name, &id
	return n.encode(p)
}

var errNotRegistered = errors.New("socketio: the namespace has no adapter before its factory has returned")

// ready reports why the namespace cannot use its adapter. It has no adapter until its factory has
// returned, and never gets one when the factory fails.
func (n *Namespace) ready() error {
	switch {
	case n == nil || n.srv == nil:
		return ErrNamespaceClosed
	case n.registered.Load():
		return nil
	case n.removed.Load():
		return ErrNamespaceClosed
	}
	return errNotRegistered
}

// broadcast sends p, the event called name, through the adapter. The namespace is ready. checked
// tells that p has an encoding within the limits.
func (b BroadcastOperator) broadcast(ctx context.Context, name string, p parser.Packet, checked bool) (result BroadcastResult, err error) {
	hooks := b.nsp.srv.hooks
	info := BroadcastInfo{Namespace: b.nsp.name, Pattern: b.nsp.Pattern(), Event: name, Rooms: b.rooms, Except: b.except, Local: b.local}
	ctx = hooks.BroadcastStart(ctx, info)
	err = errAdapterExited // unless Broadcast returns
	defer func() { hooks.BroadcastEnd(ctx, info, result, err) }()
	// An adapter need not check the packet before it publishes it. That of this package does.
	if _, checks := b.nsp.adapter.(*memoryAdapter); !checks && !checked {
		if _, invalid := b.nsp.encodeEvent(p); invalid != nil {
			err = invalid
			return result, err
		}
	}
	p.Namespace = b.nsp.name
	result, err = b.nsp.adapter.Broadcast(ctx, p, BroadcastOptions{
		Rooms: b.rooms, Except: b.except, Flags: BroadcastFlags{Local: b.local, Volatile: b.volatile},
	})
	return result, err
}
