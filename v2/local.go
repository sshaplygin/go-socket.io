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
	deliver(ctx context.Context, sid SocketID, name string, g group) error // name is that of the event
}

var (
	_ LocalSockets = localSockets{}
	_ groupSender  = localSockets{}
)

func (l localSockets) Deliver(ctx context.Context, sid SocketID, pkt parser.Packet) error {
	return l.n.socket(sid).deliver(ctx, eventName(pkt.Data), pkt)
}

func (l localSockets) encodeEvent(pkt parser.Packet) (group, error) { return l.n.encodeEvent(pkt) }

func (l localSockets) deliver(ctx context.Context, sid SocketID, name string, g group) error {
	s := l.n.socket(sid)
	if s == nil {
		return ErrSocketClosed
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
	s.mu.Lock()
	if s.ended {
		s.mu.Unlock()
		return RemoteSocket{}, false
	}
	rooms, data := l.n.adapter.SocketRooms(s.id), s.data
	s.mu.Unlock()
	return RemoteSocket{ID: s.id, Rooms: rooms, Handshake: s.remote.of(s), Data: s.remoteData(data)}, true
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

// leave is the inverse of enter.
func (n *Namespace) leave(s *Socket) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.sockets, s.id)
}

// encodeEvent encodes an EVENT without an acknowledgement ID for this namespace.
func (n *Namespace) encodeEvent(p parser.Packet) (group, error) {
	if p.Type != parser.Event || p.ID != nil {
		return group{}, parser.ErrInvalid
	}
	p.Namespace = n.name
	return n.srv.encode(p)
}

// encodeRequest is encodeEvent for a request with the acknowledgement ID id.
func (n *Namespace) encodeRequest(p parser.Packet, id uint64) (group, error) {
	if p.Type != parser.Event || p.ID != nil {
		return group{}, parser.ErrInvalid
	}
	p.Namespace, p.ID = n.name, &id
	return n.srv.encode(p)
}

var errNotRegistered = errors.New("socketio: the namespace has no adapter before its factory has returned")

// ready reports why the namespace cannot use its adapter. It has no adapter until its factory has
// returned, and never gets one when the factory fails.
func (n *Namespace) ready() error {
	switch {
	case n == nil || n.srv == nil:
		return ErrNamespaceClosed
	case !n.registered.Load():
		return errNotRegistered
	}
	return nil
}

// broadcast sends p, the event called name, through the adapter. The namespace is ready.
func (b BroadcastOperator) broadcast(ctx context.Context, name string, p parser.Packet) (result BroadcastResult, err error) {
	hooks := b.nsp.srv.hooks
	info := BroadcastInfo{Namespace: b.nsp.name, Event: name, Rooms: b.rooms, Except: b.except, Local: b.local}
	ctx = hooks.BroadcastStart(ctx, info)
	err = errAdapterExited // unless Broadcast returns
	defer func() { hooks.BroadcastEnd(ctx, info, result, err) }()
	p.Namespace = b.nsp.name
	result, err = b.nsp.adapter.Broadcast(ctx, p, BroadcastOptions{
		Rooms: b.rooms, Except: b.except, Flags: BroadcastFlags{Local: b.local},
	})
	return result, err
}
