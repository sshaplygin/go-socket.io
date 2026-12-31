package socketio

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// Adapter keeps room membership of one namespace and delivers broadcasts. The
// in-memory implementation is in this package; external adapters import this package
// and the root never imports them.
//
// Room mutations and SocketRooms are local; Sockets may query the cluster. An empty
// room filter selects all. Broadcast unions rooms, deduplicates recipients, applies
// exclusions and returns partial progress together with any error; Published means
// broker acceptance, never remote delivery or acknowledgement; a Local broadcast never
// publishes. Sockets and FetchSockets may return deduplicated partial data with a
// deadline error. ServerSideEmit success means publication was accepted. Implementations
// copy borrowed input they retain and return owned snapshots. Close releases adapter
// workers and subscriptions, never an application-owned broker client. The other methods
// may still be called after Close: they return, with an error or a result, and do not panic.
// Close must not panic, and must not call Shutdown or Close of its server, which wait for it.
// It is called on a goroutine of its own, at the same time as that of other namespaces, after
// the last socket has left the adapter: at the end of the server, or while it runs, when a
// DynamicNamespace is removed, whose failure the server logs. The next namespace of the same name can
// have its adapter, built by the factory, before that Close has returned: an adapter that keeps
// something outside of itself by the name of its namespace, such as a subscription at a broker, must not
// take that of its successor away. Server.Close waits for it without a bound, Shutdown until its ctx
// ends. No method ends its goroutine with runtime.Goexit, as FailNow of
// package testing does. In a call that the server makes under the lock of the socket (below), that
// lock can stay held for ever, and Shutdown and Close of the server then do not return. A Close that
// does it counts as failed.
//
// The server calls AddAll, Del, DelAll and SocketRooms while it holds the lock of the
// socket, also on the goroutine that reads the connection, and SocketRooms in Server.Snapshot
// too, while every change of the server waits. These four neither block, on I/O
// for example, nor call LocalSockets. LocalSockets takes the lock of the socket, so an
// adapter holds no lock that one of the four needs while it calls LocalSockets: a broadcast
// that waits for the socket and a join that holds it would deadlock.
//
// An adapter may have the capability SocketCommander, which is found by type assertion.
type Adapter interface {
	AddAll(sid SocketID, rooms []Room)
	Del(sid SocketID, room Room)
	DelAll(sid SocketID)
	Broadcast(ctx context.Context, pkt parser.Packet, opts BroadcastOptions) (BroadcastResult, error)
	Sockets(ctx context.Context, rooms []Room) ([]SocketID, error)
	SocketRooms(sid SocketID) []Room
	FetchSockets(ctx context.Context, opts BroadcastOptions) ([]RemoteSocket, error)
	ServerSideEmit(ctx context.Context, event string, args ...any) error
	Close() error
}

// AdapterFactory builds the adapter of nsp. The server calls it from Server.Namespace, and for a
// CONNECT that a rule of Server.NamespaceFunc takes, with its own context, which is cancelled when
// Shutdown or Close begins. That context bounds only the factory call: an adapter derives no lifetime
// from it and lives until Adapter.Close.
//
// Calls for different namespaces run at the same time, so a factory is safe for concurrent
// use. For the name of a DynamicNamespace that was removed the factory is called again, also while the
// Close of its last adapter runs: two adapters of one name can be open then, and more when Close takes
// long (DynamicNamespace.Max). The server owns an adapter returned with a nil error and closes it
// once. A nil adapter with a nil error is a failure. An adapter returned together with an error is
// ignored and not closed: it stays with the factory.
//
// The server calls the factory on a goroutine of its own and does not recover a panic,
// which therefore ends the process. A factory that ends that goroutine with runtime.Goexit,
// as testing.T.FailNow does, also in the Error method of the error it returned, has failed.
//
// A factory may register middleware, callbacks and event handlers on nsp with Namespace.Use,
// OnConnect, OnDisconnect and OnRaw, Event.Handle and AckEvent.Handle. They are in force for
// the first client, because nsp accepts one only after the factory returned, and are gone with
// nsp when the factory fails.
//
// Until it has returned, a factory must not broadcast through nsp or ask it for its sockets,
// for which Event.EmitTo, Namespace.RoomLen and Namespace.Sockets return an error, call Server.Namespace for the name of nsp, or call Shutdown or Close of
// its server.
type AdapterFactory func(ctx context.Context, nsp *Namespace) (Adapter, error)

// LocalSockets is the seam through which an adapter reaches the sockets of its own
// server. A namespace hands it out through Namespace.LocalSockets; an adapter that
// receives a broadcast from a peer selects local recipients from its own room
// membership and calls Deliver for each. The memory adapter takes it as a constructor
// argument, so its conformance tests run against a test double before the runtime exists.
//
// Both methods may wait for the lock of the socket, which the server holds while it calls
// Adapter.AddAll, Del, DelAll or SocketRooms. An adapter therefore calls neither from these
// four methods, nor while it holds a lock that one of them needs. Snapshot also encodes the
// data of the socket, whose MarshalJSON method can block and can use the server: an adapter
// holds no lock at all while it calls Snapshot.
type LocalSockets interface {
	// Deliver queues pkt on the local socket sid and returns nil only when it was
	// enqueued; BroadcastResult.LocalRecipients counts those successes. A socket that
	// is gone yields an error matching ErrSocketClosed, a full queue ErrWriteBufferFull.
	Deliver(ctx context.Context, sid SocketID, pkt parser.Packet) error
	// Snapshot returns the RemoteSocket of the local socket sid, with the Handshake
	// already passed through RedactHandshake as the RemoteSocket godoc requires; false
	// when the socket is gone. For data that cannot be encoded it returns true and nil Data,
	// and the server logs the error once for each value of SetData.
	Snapshot(sid SocketID) (RemoteSocket, bool)
}

// VolatileDeliverer is implemented by the value of Namespace.LocalSockets. An adapter that
// broadcasts with BroadcastFlags.Volatile, or receives such a message from a peer, calls
// DeliverVolatile in place of LocalSockets.Deliver, under the same rules for its locks.
type VolatileDeliverer interface {
	// DeliverVolatile queues pkt on the local socket sid, or drops it when the client connection is
	// not ready for it (Socket.Volatile). queued is false without an error when it was dropped;
	// BroadcastResult.LocalRecipients counts those that were queued. The errors are those of
	// Deliver, without ErrWriteBufferFull.
	DeliverVolatile(ctx context.Context, sid SocketID, pkt parser.Packet) (queued bool, err error)
}

// BroadcastOptions selects the recipients of Adapter.Broadcast and FetchSockets.
type BroadcastOptions struct {
	Rooms, Except []Room
	Flags         BroadcastFlags
}

// BroadcastFlags selects how far a broadcast or query reaches and how it is delivered. Local
// restricts the operation to the server's own sockets; a local operation never publishes.
// Volatile has an effect on a broadcast only: it is delivered through VolatileDeliverer, on each
// server that gets it. The other flags of the Node adapter (compress, timeout) are not part of
// this contract: a later stage may add them as further fields, so construct the struct with
// field names.
type BroadcastFlags struct{ Local, Volatile bool }

// RemoteSocket is an owned metadata snapshot of a socket, possibly on another node,
// shaped like an entry of Node's fetchSockets: ID, Rooms, Handshake and Data.
//
// Handshake is a JSON object with the Node key names (headers, time, address, xdomain,
// secure, issued, url, query). The guarantee is exactly this: no auth key, and no
// authorization, cookie or proxy-authorization entry in headers (names compared
// without case); the producer drops them, which for a snapshot decoded from a peer is
// the adapter that decoded it, by calling RedactHandshake. Nothing else is redacted: url, query, address and every
// other header may carry credentials and are passed through as Node does. Data is the slot of Node's socket.data: nil
// means none, otherwise valid JSON; binary values are not representable. The application sets
// it with SetData. A producer that encodes Data itself and cannot do so returns the entries it
// can and an error. A socket of this server, which LocalSockets.Snapshot encodes, has nil Data
// also when its value has no encoding; the server logs that, and FetchSockets of the in-memory
// adapter returns the entry without an error. Producers copy every slice, and mutating a
// snapshot must not change adapter state.
type RemoteSocket struct {
	ID        SocketID
	Rooms     []Room
	Handshake json.RawMessage
	Data      json.RawMessage
}

// RedactHandshake returns a copy of the Handshake object h without the auth key and
// without the authorization, cookie and proxy-authorization entries of headers (names
// compared without case); every other key and header is kept byte for byte. It is the
// one implementation of the RemoteSocket guarantee: the server uses it for local
// snapshots and an adapter calls it on a Handshake decoded from a peer, because a Node
// peer sends the omitted values. nil yields nil; h that is not a JSON object yields an
// error. Kept members are written in source order without whitespace between them, and
// the result never aliases h. It lives in the root package, which adapters already
// import and which the graph allows to call it without an import of adapter/....
func RedactHandshake(h json.RawMessage) (json.RawMessage, error) { return redactHandshake(h) }

// memoryAdapter is the in-memory Adapter of a single server, after socket.io-adapter's
// in-memory Adapter. It keeps the membership in both directions and reaches sockets only
// through LocalSockets. Every lock is released before LocalSockets is called, as Adapter
// requires, so a
// recipient that blocks in Deliver, or a Snapshot that reads the adapter, delays no
// membership change.
type memoryAdapter struct {
	local LocalSockets

	mu    sync.RWMutex
	rooms map[Room]map[SocketID]struct{}
	sids  map[SocketID]map[Room]struct{}
}

var (
	_ Adapter         = (*memoryAdapter)(nil)
	_ SocketCommander = (*memoryAdapter)(nil)
)

// newMemoryAdapter returns an empty in-memory adapter that delivers through local.
func newMemoryAdapter(local LocalSockets) *memoryAdapter {
	return &memoryAdapter{
		local: local,
		rooms: make(map[Room]map[SocketID]struct{}),
		sids:  make(map[SocketID]map[Room]struct{}),
	}
}

// memoryAdapterFactory is the default AdapterFactory: an in-memory adapter over
// nsp.LocalSockets(). The adapter derives nothing from ctx.
func memoryAdapterFactory(_ context.Context, nsp *Namespace) (Adapter, error) {
	local := nsp.LocalSockets()
	if local == nil {
		return nil, fmt.Errorf("socketio: memory adapter: namespace %q has no local sockets", nsp.Name())
	}
	return newMemoryAdapter(local), nil
}

// AddAll adds sid to rooms. Like Node, it records sid even when rooms is empty.
func (a *memoryAdapter) AddAll(sid SocketID, rooms []Room) {
	a.mu.Lock()
	defer a.mu.Unlock()
	joined := a.sids[sid]
	if joined == nil {
		joined = make(map[Room]struct{}, len(rooms))
		a.sids[sid] = joined
	}
	for _, room := range rooms {
		joined[room] = struct{}{}
		members := a.rooms[room]
		if members == nil {
			members = make(map[SocketID]struct{})
			a.rooms[room] = members
		}
		members[sid] = struct{}{}
	}
}

// Del removes sid from room and drops the room once it is empty. Like Node, sid stays
// recorded with no rooms after it left its last one.
func (a *memoryAdapter) Del(sid SocketID, room Room) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.sids[sid], room)
	a.leaveLocked(sid, room)
}

// DelAll removes sid from every room and forgets it.
func (a *memoryAdapter) DelAll(sid SocketID) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for room := range a.sids[sid] {
		a.leaveLocked(sid, room)
	}
	delete(a.sids, sid)
}

func (a *memoryAdapter) leaveLocked(sid SocketID, room Room) {
	members, ok := a.rooms[room]
	if !ok {
		return
	}
	delete(members, sid)
	if len(members) == 0 {
		delete(a.rooms, room)
	}
}

// selectLocked returns the IDs in any of rooms, or every recorded ID when rooms is
// empty, without the members of any except room; each ID once. a.mu must be held.
func (a *memoryAdapter) selectLocked(rooms, except []Room) []SocketID {
	var excluded map[SocketID]struct{}
	for _, room := range except {
		for sid := range a.rooms[room] {
			if excluded == nil {
				excluded = make(map[SocketID]struct{})
			}
			excluded[sid] = struct{}{}
		}
	}
	if len(rooms) == 0 {
		ids := make([]SocketID, 0, len(a.sids))
		for sid := range a.sids {
			if _, skip := excluded[sid]; !skip {
				ids = append(ids, sid)
			}
		}
		return ids
	}
	var ids []SocketID
	seen := make(map[SocketID]struct{})
	for _, room := range rooms {
		for sid := range a.rooms[room] {
			_, skip := excluded[sid]
			if _, dup := seen[sid]; skip || dup {
				continue
			}
			seen[sid] = struct{}{}
			ids = append(ids, sid)
		}
	}
	return ids
}

// Broadcast delivers pkt to the selected sockets one after another and never
// publishes. A failed delivery is reported and not retried, and the remaining
// recipients are still tried; once ctx is done no further delivery starts.
// LocalRecipients counts the deliveries that succeeded, without the volatile messages that
// were dropped; a LocalSockets without VolatileDeliverer gets them as any other. The error reports the
// failures grouped by cause (see deliveryFailures), so its size does not grow with
// the number of recipients. It matches with errors.Is ErrSocketClosed,
// ErrWriteBufferFull, ctx.Err() when ctx ended the broadcast, the first
// maxFailureCauses other causes and the first of the causes after them; those later
// causes are otherwise only counted.
//
// The sockets of a namespace share the bytes of one encoding (groupSender). A packet that
// cannot be encoded for them is sent to nobody, and its error returned once.
func (a *memoryAdapter) Broadcast(ctx context.Context, pkt parser.Packet, opts BroadcastOptions) (BroadcastResult, error) {
	deliver := func(sid SocketID) (bool, error) { return true, a.local.Deliver(ctx, sid, pkt) }
	if local, ok := a.local.(groupSender); ok {
		g, err := local.encodeEvent(pkt)
		if err != nil {
			return BroadcastResult{}, err
		}
		g.volatile = opts.Flags.Volatile
		name := eventName(pkt.Data)
		deliver = func(sid SocketID) (bool, error) { return local.deliver(ctx, sid, name, g) }
	} else if local, ok := a.local.(VolatileDeliverer); ok && opts.Flags.Volatile {
		deliver = func(sid SocketID) (bool, error) { return local.DeliverVolatile(ctx, sid, pkt) }
	}
	dropped := 0
	n, err := a.forEach(ctx, "broadcast", opts, func(sid SocketID) error {
		queued, err := deliver(sid)
		if err == nil && !queued {
			dropped++
		}
		return err
	})
	return BroadcastResult{LocalRecipients: n - dropped}, err
}

// forEach calls do for each socket that opts selects now, one after another and without a
// lock, until ctx is done. It returns the number of calls without an error and the error that
// Broadcast documents, in which operation names the caller.
func (a *memoryAdapter) forEach(ctx context.Context, operation string, opts BroadcastOptions, do func(SocketID) error) (n int, err error) {
	a.mu.RLock()
	ids := a.selectLocked(opts.Rooms, opts.Except)
	a.mu.RUnlock()
	var failures deliveryFailures
	var stopped error
	for i, sid := range ids {
		if err := ctx.Err(); err != nil {
			stopped = fmt.Errorf("socketio: %s stopped with %d of %d recipients not tried: %w", operation, len(ids)-i, len(ids), err)
			break
		}
		if err := do(sid); err != nil {
			failures.add(sid, err)
			continue
		}
		n++
	}
	return n, errors.Join(append(failures.errs(operation, len(ids)), stopped)...)
}

// SocketsJoin implements SocketCommander.
func (a *memoryAdapter) SocketsJoin(ctx context.Context, opts BroadcastOptions, rooms []Room) (CommandResult, error) {
	return a.command(ctx, "SocketsJoin", opts, func(l LocalCommander, sid SocketID) error { return l.Join(sid, rooms) })
}

// SocketsLeave implements SocketCommander.
func (a *memoryAdapter) SocketsLeave(ctx context.Context, opts BroadcastOptions, rooms []Room) (CommandResult, error) {
	return a.command(ctx, "SocketsLeave", opts, func(l LocalCommander, sid SocketID) error { return l.Leave(sid, rooms) })
}

// DisconnectSockets implements SocketCommander.
func (a *memoryAdapter) DisconnectSockets(ctx context.Context, opts BroadcastOptions, closeSession bool) (CommandResult, error) {
	return a.command(ctx, "DisconnectSockets", opts, func(l LocalCommander, sid SocketID) error { return l.Disconnect(sid, closeSession) })
}

// command applies one command to the selected sockets and never publishes. Over a LocalSockets
// without LocalCommander it returns an error matching errors.ErrUnsupported. The errors of
// other failures are grouped as those of Broadcast.
func (a *memoryAdapter) command(ctx context.Context, operation string, opts BroadcastOptions, apply func(LocalCommander, SocketID) error) (CommandResult, error) {
	local, ok := a.local.(LocalCommander)
	if !ok {
		return CommandResult{}, fmt.Errorf("socketio: %s: the LocalSockets of the adapter are no LocalCommander: %w", operation, errors.ErrUnsupported)
	}
	gone := 0
	n, err := a.forEach(ctx, operation, opts, func(sid SocketID) error {
		err := apply(local, sid)
		if errors.Is(err, ErrSocketClosed) {
			gone++
			return nil
		}
		return err
	})
	return CommandResult{LocalSockets: n - gone}, err
}

const (
	// maxFailureCauses bounds the causes other than the two sentinels that a broadcast
	// error reports one by one; failures of further causes are counted together under
	// the first of them.
	maxFailureCauses = 8
	// maxFailureSamples bounds the socket IDs a broadcast error names per cause.
	maxFailureSamples = 3
)

// deliveryFailures groups the failed deliveries of one broadcast, or the failures of one
// command, by cause: the two failures of the LocalSockets contract (ErrSocketClosed,
// ErrWriteBufferFull) by their sentinel, always in a group of their own, any other error by
// its message. A group keeps its first error, which the reported error wraps, a count and a
// few socket IDs.
type deliveryFailures struct {
	groups   []failureGroup
	others   int // groups of causes other than the sentinels
	overflow *failureGroup
}

type failureGroup struct {
	cause   string
	first   error
	count   int
	samples []SocketID
}

func (f *deliveryFailures) add(sid SocketID, err error) {
	cause, sentinel := err.Error(), true
	switch {
	case errors.Is(err, ErrSocketClosed):
		cause = ErrSocketClosed.Error()
	case errors.Is(err, ErrWriteBufferFull):
		cause = ErrWriteBufferFull.Error()
	default:
		sentinel = false
	}
	var g *failureGroup
	for i := range f.groups {
		if f.groups[i].cause == cause {
			g = &f.groups[i]
			break
		}
	}
	switch {
	case g != nil:
	case sentinel || f.others < maxFailureCauses:
		if !sentinel {
			f.others++
		}
		f.groups = append(f.groups, failureGroup{cause: cause, first: err})
		g = &f.groups[len(f.groups)-1]
	default:
		if f.overflow == nil {
			f.overflow = &failureGroup{first: err}
		}
		g = f.overflow
	}
	g.count++
	if len(g.samples) < maxFailureSamples {
		g.samples = append(g.samples, sid)
	}
}

// errs returns one error per group, out of total selected recipients of operation.
func (f *deliveryFailures) errs(operation string, total int) []error {
	out := make([]error, 0, len(f.groups)+1)
	for _, g := range f.groups {
		out = append(out, fmt.Errorf("socketio: %s: %d of %d recipients failed (for example %q): %w", operation, g.count, total, g.samples, g.first))
	}
	if g := f.overflow; g != nil {
		out = append(out, fmt.Errorf("socketio: %s: %d of %d recipients failed with further causes (for example %q): %w", operation, g.count, total, g.samples, g.first))
	}
	return out
}

// Sockets returns the IDs of the selected sockets that are still present, as Node's
// sockets lists only sockets of the namespace; Snapshot is the presence check of the
// seam. A single server expects no peer, so it returns at once with a nil error.
func (a *memoryAdapter) Sockets(_ context.Context, rooms []Room) ([]SocketID, error) {
	a.mu.RLock()
	ids := a.selectLocked(rooms, nil)
	a.mu.RUnlock()
	present := ids[:0]
	for _, sid := range ids {
		if _, ok := a.local.Snapshot(sid); ok {
			present = append(present, sid)
		}
	}
	return present, nil
}

// SocketRooms returns a copy of the rooms of sid: nil when sid is not recorded, an
// empty slice when it is recorded in no room.
func (a *memoryAdapter) SocketRooms(sid SocketID) []Room {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.roomsLocked(sid)
}

func (a *memoryAdapter) roomsLocked(sid SocketID) []Room {
	joined, ok := a.sids[sid]
	if !ok {
		return nil
	}
	rooms := make([]Room, 0, len(joined))
	for room := range joined {
		rooms = append(rooms, room)
	}
	return rooms
}

// FetchSockets returns the Snapshot of each selected socket that is still present.
// Rooms is the adapter's membership at selection time, as a Node socket reports the
// rooms of its adapter; Handshake and Data are the Snapshot's, which the seam returns
// owned and redacted. A single server expects no peer, so it returns at once with a
// nil error.
func (a *memoryAdapter) FetchSockets(_ context.Context, opts BroadcastOptions) ([]RemoteSocket, error) {
	a.mu.RLock()
	ids := a.selectLocked(opts.Rooms, opts.Except)
	rooms := make([][]Room, len(ids))
	for i, sid := range ids {
		rooms[i] = a.roomsLocked(sid)
	}
	a.mu.RUnlock()
	out := make([]RemoteSocket, 0, len(ids))
	for i, sid := range ids {
		rs, ok := a.local.Snapshot(sid)
		if !ok {
			continue
		}
		rs.Rooms = rooms[i]
		out = append(out, rs)
	}
	return out, nil
}

// ServerSideEmit has no peer to publish to on a single server and returns nil, as
// Node's in-memory adapter neither delivers nor fails a server-side emit.
func (*memoryAdapter) ServerSideEmit(context.Context, string, ...any) error { return nil }

// Close returns nil: the adapter owns no worker or subscription. As in Node, the
// adapter keeps working after Close, and closing it again is harmless.
func (*memoryAdapter) Close() error { return nil }
