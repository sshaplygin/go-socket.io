package socketio

import (
	"context"
	"slices"
)

// Rooms returns the rooms of the socket in no particular order, that of its ID included. It is
// empty until every middleware has accepted the socket, also when one of them has called Join,
// and once the socket has ended (LastRooms). The caller owns the result.
func (s *Socket) Rooms() []Room {
	if s == nil || s.ses == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended || !s.joined {
		return nil
	}
	return s.nsp.adapter.SocketRooms(s.id)
}

// LastRooms returns the rooms that the socket was in when it ended, in no particular order, that of
// its ID included. It is nil before the end, and for a socket that ended before every middleware had
// accepted it. The caller owns the result.
//
// It serves the "disconnecting" event of Node: the function of Namespace.OnDisconnect tells the rooms
// who has left. The socket is out of them by then, so it does not get the message itself. The result
// is empty, not nil, for a socket that had left every room, that of its ID too, and To without rooms
// selects the whole namespace, so the length has to be checked:
//
//	nsp.OnDisconnect(func(ctx context.Context, s *socketio.Socket, reason string) {
//		if rooms := s.LastRooms(); len(rooms) > 0 {
//			_, _ = left.EmitTo(ctx, nsp.To(rooms...), s.ID())
//		}
//	})
func (s *Socket) LastRooms() []Room {
	if s == nil || s.ses == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.lastRooms)
}

// LeaveAll removes the socket from every room except that of its ID. In a middleware it
// forgets the rooms joined so far. It returns nil, also for a socket that has ended, which is
// in no room.
func (s *Socket) LeaveAll() error {
	if s == nil || s.ses == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return nil
	}
	rooms := slices.Clone(s.early)
	if s.joined {
		rooms = s.nsp.adapter.SocketRooms(s.id)
	}
	s.changeRooms(nil, slices.DeleteFunc(rooms, func(r Room) bool { return r == s.id }))
	return nil
}

// To selects the sockets of the namespace in any of rooms, or all of them when there is none,
// without this socket: Namespace.To(rooms...).Except(s.ID()). It also works once the socket has
// ended.
func (s *Socket) To(rooms ...Room) BroadcastOperator {
	if s == nil {
		return BroadcastOperator{}
	}
	return s.nsp.To(rooms...).Except(s.id)
}

// RoomLen returns the number of sockets in room, as Sockets finds them.
func (n *Namespace) RoomLen(ctx context.Context, room Room) (int, error) {
	ids, err := n.Sockets(ctx, room)
	return len(ids), err
}

// Sockets returns the IDs of the sockets in any of rooms, each once and in no particular
// order, or of every socket of the namespace when there is no room. It asks the adapter, so
// it counts the sockets of the whole cluster. A socket is found from the moment every
// middleware has accepted it until it ends.
//
// An adapter that has not heard from every server in time returns the sockets it knows
// together with an error. The error matches ErrNamespaceClosed for a nil or zero Namespace; an
// AdapterFactory gets an error for the namespace it receives, which has no adapter yet.
//
// The in-memory adapter encodes the data of every socket it finds (SetData).
func (n *Namespace) Sockets(ctx context.Context, rooms ...Room) ([]SocketID, error) {
	if err := n.ready(); err != nil {
		return nil, err
	}
	return n.adapter.Sockets(ctx, rooms)
}
