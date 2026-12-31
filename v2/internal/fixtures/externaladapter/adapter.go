// Package externaladapter is a compile-only stand-in for an external adapter
// module. It imports root contracts; root must never import this package.
// Factory and methods must not be used as a functioning adapter.
package externaladapter

import (
	"context"
	"encoding/json"
	"time"

	sio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

type Adapter struct{}

var _ sio.Adapter = (*Adapter)(nil)
var _ sio.SocketCommander = (*Adapter)(nil)
var _ sio.AdapterFactory = New

// New has the AdapterFactory signature, including the ctx of the readiness contract.
func New(ctx context.Context, n *sio.Namespace) (sio.Adapter, error) {
	_ = ctx
	// Prove external modules can reach namespace metadata without a reverse import.
	_ = n.Logger()
	// ...and the local sockets they deliver a received broadcast to.
	_ = n.LocalSockets()
	// ...and apply a command to.
	_, _ = n.LocalSockets().(sio.LocalCommander)
	// ...and deliver a broadcast with BroadcastFlags.Volatile to.
	_, _ = n.LocalSockets().(sio.VolatileDeliverer)
	return nil, sio.ErrNotImplemented
}

// The roadmap membership methods have no error return. These compile-only mock
// methods panic with the sentinel rather than pretend a mutation succeeded.
func (*Adapter) AddAll(sio.SocketID, []sio.Room)     { panic(sio.ErrNotImplemented) }
func (*Adapter) Del(sio.SocketID, sio.Room)          { panic(sio.ErrNotImplemented) }
func (*Adapter) DelAll(sio.SocketID)                 { panic(sio.ErrNotImplemented) }
func (*Adapter) SocketRooms(sio.SocketID) []sio.Room { panic(sio.ErrNotImplemented) }
func (*Adapter) Broadcast(context.Context, parser.Packet, sio.BroadcastOptions) (sio.BroadcastResult, error) {
	return sio.BroadcastResult{}, sio.ErrNotImplemented
}
func (*Adapter) Sockets(context.Context, []sio.Room) ([]sio.SocketID, error) {
	return nil, sio.ErrNotImplemented
}
func (*Adapter) FetchSockets(context.Context, sio.BroadcastOptions) ([]sio.RemoteSocket, error) {
	return nil, sio.ErrNotImplemented
}
func (*Adapter) ServerSideEmit(context.Context, string, ...any) error { return sio.ErrNotImplemented }
func (*Adapter) Close() error                                         { return sio.ErrNotImplemented }

// Publish sends one message to a broker, as an adapter of another module reports it.
func Publish(ctx context.Context, n *sio.Namespace, kind string, message []byte, send func(context.Context, []byte) error) error {
	h, m, start := n.Hooks(), sio.AdapterMessage{Namespace: n.Name(), Pattern: n.Pattern(), Kind: kind, Bytes: len(message)}, time.Now()
	ctx = h.AdapterPublishStart(ctx, m)
	err := send(ctx, message)
	h.AdapterPublishEnd(ctx, m, err, time.Since(start))
	return err
}

func (*Adapter) SocketsJoin(context.Context, sio.BroadcastOptions, []sio.Room) (sio.CommandResult, error) {
	return sio.CommandResult{}, sio.ErrNotImplemented
}
func (*Adapter) SocketsLeave(context.Context, sio.BroadcastOptions, []sio.Room) (sio.CommandResult, error) {
	return sio.CommandResult{}, sio.ErrNotImplemented
}
func (*Adapter) DisconnectSockets(context.Context, sio.BroadcastOptions, bool) (sio.CommandResult, error) {
	return sio.CommandResult{}, sio.ErrNotImplemented
}

// Local is a test double of the namespace side of the seam, as the conformance suite
// of the memory adapter uses it before the runtime exists.
type Local struct{}

var _ sio.LocalSockets = (*Local)(nil)
var _ sio.LocalCommander = (*Local)(nil)
var _ sio.VolatileDeliverer = (*Local)(nil)

func (*Local) Deliver(context.Context, sio.SocketID, parser.Packet) error { return nil }
func (*Local) DeliverVolatile(context.Context, sio.SocketID, parser.Packet) (bool, error) {
	return true, nil
}
func (*Local) Snapshot(sio.SocketID) (sio.RemoteSocket, bool) { return sio.RemoteSocket{}, false }
func (*Local) Join(sio.SocketID, []sio.Room) error            { return nil }
func (*Local) Leave(sio.SocketID, []sio.Room) error           { return nil }
func (*Local) Disconnect(sio.SocketID, bool) error            { return nil }

// FromPeer builds a RemoteSocket from the fields of a snapshot decoded off the wire
// (the decoding is adapter/codec's job and imports no root type). The adapter, not the
// codec, calls the one redaction helper, which lives in the root package.
func FromPeer(id sio.SocketID, rooms []sio.Room, handshake, data json.RawMessage) (sio.RemoteSocket, error) {
	h, err := sio.RedactHandshake(handshake)
	if err != nil {
		return sio.RemoteSocket{}, err
	}
	return sio.RemoteSocket{ID: id, Rooms: rooms, Handshake: h, Data: data}, nil
}
