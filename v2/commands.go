package socketio

import (
	"context"
	"slices"

	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// SocketCommander is an optional capability of an Adapter: it changes the rooms of a selection
// of sockets and ends them. It is found by type assertion, as Namespace.Commands does. The
// adapter of a nil Options.Adapter has it.
//
// The selection is that of a broadcast: the sockets in any of opts.Rooms, or all of the
// namespace when there is none, without those in any of opts.Except, each once. It is taken
// once, at the start. A socket that ends before its turn is not counted and is no error, and
// one that is in the room already, or not in it, is counted. A socket is selected from the
// moment every middleware has accepted it.
//
// A nil error means that every selected socket of this server was handled and, unless
// opts.Flags.Local is set or there is no broker, that the broker accepted the command. It does
// not mean that another server has executed it. ctx bounds the loop over the local sockets and
// the publication: it is checked before each socket, and when it has ended the error matches
// ctx.Err(). An error comes with the partial result. What was applied stays applied, and
// nothing is retried.
//
// Implementations apply a command to the sockets of their server through LocalCommander. They
// are safe for concurrent use and copy the rooms that they retain.
type SocketCommander interface {
	// SocketsJoin adds the selected sockets to rooms, as Socket.Join does.
	SocketsJoin(ctx context.Context, opts BroadcastOptions, rooms []Room) (CommandResult, error)
	// SocketsLeave removes the selected sockets from rooms, as Socket.Leave does.
	SocketsLeave(ctx context.Context, opts BroadcastOptions, rooms []Room) (CommandResult, error)
	// DisconnectSockets ends the selected sockets as Socket.Disconnect does or, with
	// closeSession, closes their client connections as Socket.Close does. It returns when they
	// have ended, before their messages are written and before OnDisconnect ran, so a handler can
	// end its own socket with it. The context of that handler ends with the socket, so it is not
	// the ctx to pass. For a socket whose client has no CONNECT ack yet the end is recorded, as
	// Socket.Disconnect documents, and the socket is counted.
	//
	// Above 64 ended sockets of one client connection whose handler still runs, the connection
	// closes, also without closeSession.
	DisconnectSockets(ctx context.Context, opts BroadcastOptions, closeSession bool) (CommandResult, error)
}

// CommandResult reports what a command of SocketCommander achieved: LocalSockets counts the
// sockets of this server that it was applied to, and Published records that the broker
// accepted it, never that another server executed it.
type CommandResult struct {
	LocalSockets int
	Published    bool
}

// LocalCommander is implemented by the value of Namespace.LocalSockets. An adapter applies the
// commands of SocketCommander through it, so that they take the path of Socket.Join,
// Socket.Leave, Socket.Disconnect and Socket.Close, and does not change its own membership: the
// server calls AddAll, Del and DelAll of the adapter from these methods.
//
// They take the lock of the socket. As for LocalSockets, an adapter calls none of them from
// AddAll, Del, DelAll or SocketRooms, nor while it holds a lock that one of these needs. A
// socket that is gone yields an error matching ErrSocketClosed.
type LocalCommander interface {
	// Join adds the socket sid to rooms, as Socket.Join does.
	Join(sid SocketID, rooms []Room) error
	// Leave removes the socket sid from rooms, as Socket.Leave does.
	Leave(sid SocketID, rooms []Room) error
	// Disconnect ends the socket sid as Socket.Disconnect does or, with closeSession, closes its
	// client connection as Socket.Close does.
	Disconnect(sid SocketID, closeSession bool) error
}

var _ LocalCommander = localSockets{}

func (l localSockets) Join(sid SocketID, rooms []Room) error {
	return l.n.socket(sid).updateRooms(rooms, nil)
}

func (l localSockets) Leave(sid SocketID, rooms []Room) error {
	return l.n.socket(sid).updateRooms(nil, rooms)
}

func (l localSockets) Disconnect(sid SocketID, closeSession bool) error {
	how := leaveNamespace
	if closeSession {
		how = leaveSession
	}
	if !l.n.socket(sid).exit(how) {
		return ErrSocketClosed
	}
	return nil
}

// Commands returns the SocketCommander of the namespace's adapter, or nil when the adapter does
// not have this capability. It returns nil too for a nil or zero Namespace and for one whose
// AdapterFactory has not returned.
func (n *Namespace) Commands() SocketCommander {
	if n.ready() != nil {
		return nil
	}
	c, _ := n.adapter.(SocketCommander)
	return c
}

// SendPacket broadcasts p to the selection: an EVENT without an acknowledgement ID, with any
// number of arguments. It sends p to the namespace of the selection, whatever p.Namespace is;
// any other packet is parser.ErrInvalid. It copies p before it returns. The result and the
// errors are those of Event.EmitTo: a packet that cannot be encoded, or that is over a limit
// of Options, is sent to nobody.
func (b BroadcastOperator) SendPacket(ctx context.Context, p parser.Packet) (BroadcastResult, error) {
	if err := b.nsp.ready(); err != nil {
		return BroadcastResult{}, err
	}
	// An adapter need not check the packet before it publishes it.
	if _, err := b.nsp.encodeEvent(p); err != nil {
		return BroadcastResult{}, err
	}
	return b.broadcast(ctx, eventName(p.Data), p)
}

// Flush waits until every message queued on the client connection before the call, those of its
// other namespaces included, has been written to the transport. It does not mean that the
// client has read them. A sender that is faster than its client can call it to stay below the
// limits of the outbound queue.
//
// Until the client has its CONNECT ack, the messages of the socket wait behind the ack, and
// Flush waits for both and for what the socket sends until then. A Flush in a middleware or in
// Namespace.OnConnect, which the ack waits for, therefore lasts until its ctx ends.
//
// The error is that of ctx when ctx ends first, and matches ErrSocketClosed when the socket has
// ended or ends first, also when its messages are still written after that, as after
// Disconnect.
func (s *Socket) Flush(ctx context.Context) error {
	if !s.Connected() {
		return ErrSocketClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	written := make(chan struct{})
	s.mu.Lock()
	switch {
	case s.ended: // its context is cancelled
	case s.acked:
		s.ses.out.flush(written)
	default:
		s.flushes = append(s.flushes, written)
	}
	s.mu.Unlock()
	var err error
	select {
	case <-written:
		return nil
	case <-ctx.Done():
		err = ctx.Err()
	case <-s.ctx.Done():
		err = ErrSocketClosed
	}
	s.mu.Lock()
	s.flushes = slices.DeleteFunc(s.flushes, func(c chan struct{}) bool { return c == written })
	s.ses.out.unflush(written)
	s.mu.Unlock()
	select {
	case <-written: // meanwhile
		return nil
	default:
		return err
	}
}
