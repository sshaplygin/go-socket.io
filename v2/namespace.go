package socketio

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// Namespace is a Socket.IO namespace. Server.Namespace creates one, and so does a CONNECT to a name
// that a rule of Server.NamespaceFunc accepts. The server owns its adapter: Server.Shutdown or
// Server.Close closes it, or the removal of a namespace of a rule (DynamicNamespace). Its methods are
// safe for concurrent use.
//
// For each client that connects, the server creates a Socket and runs the middleware of Use
// in the order of registration and then the function of OnConnect. When all return nil, the
// client gets the CONNECT ack; the first error rejects it with a CONNECT_ERROR. They run on
// a goroutine of their own, at most Options.MaxConcurrentConnects of them for one client
// connection, within Options.ConnectTimeout.
//
// Use, OnConnect, OnDisconnect and OnError can be called at any time, also by the AdapterFactory on
// the namespace it receives. A registration applies to the sockets whose middleware starts
// after it returned. They return an error for a nil function, and one that matches
// ErrNamespaceClosed once Shutdown or Close of the server has begun, or the namespace was removed
// (DynamicNamespace). The same holds for
// Event.Handle, AckEvent.Handle and OnRaw, except that a handler also gets the events of the
// sockets that are connected already.
//
// A panic of any of these functions is not recovered: it ends the process.
type Namespace struct {
	srv        *Server // nil only in the zero Namespace
	name       string
	local      LocalSockets // nil only in the zero Namespace
	adapter    Adapter      // set before registered
	registered atomic.Bool
	removed    atomic.Bool   // of a dynamic namespace that is no longer registered
	child      *child        // nil for an ordinary namespace
	acks       atomic.Uint64 // the acknowledgement IDs taken (ackID)

	mu       sync.RWMutex // see session for the lock order
	calls    callbacks
	handlers map[string]handler // of the descriptors, by event name
	raw      RawHandler
	sockets  map[SocketID]*Socket // that the middleware has accepted and that have not ended

	// connected are those whose CONNECT ack is queued, in no order (Socket.place). Unlike a map
	// it gives its first sockets in a time that does not depend on how many it has or had.
	connected []*Socket
}

func newNamespace(srv *Server, name string) *Namespace {
	n := &Namespace{srv: srv, name: name, handlers: make(map[string]handler), sockets: make(map[SocketID]*Socket)}
	n.local = localSockets{n}
	return n
}

// callbacks are the functions that the application has registered on a namespace. A socket
// has a copy.
type callbacks struct {
	middleware   []Middleware // only ever appended to, so the copies can share it
	onConnect    func(context.Context, *Socket) error
	onDisconnect func(context.Context, *Socket, string)
	onError      func(context.Context, *Socket, error)
}

var (
	errNilCallback       = errors.New("socketio: nil function")
	errAlreadyRegistered = errors.New("socketio: a function is already registered")
)

// register calls set under the lock, unless shutdown has begun or the namespace was removed.
func (n *Namespace) register(set func(*callbacks) error) error {
	if n == nil || n.srv == nil || n.removed.Load() || n.srv.ending() {
		return ErrNamespaceClosed
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	return set(&n.calls)
}

func (n *Namespace) callbacks() callbacks {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.calls
}

// handle registers the handler of a descriptor.
func (n *Namespace) handle(name string, h handler) error {
	return n.register(func(*callbacks) error {
		if n.handlers[name] != nil {
			return fmt.Errorf("%w for the event %q", errAlreadyRegistered, name)
		}
		n.handlers[name] = h
		return nil
	})
}

// handler returns the handler of the event called name, or nil, and that of OnRaw.
func (n *Namespace) handler(name string) (handler, RawHandler) {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.handlers[name], n.raw
}

// ackID returns the ID of a new request to any socket of the namespace. None is used twice:
// a client that reconnects can send an old answer over its new connection, and that then
// completes no other request.
func (n *Namespace) ackID() (uint64, error) {
	id := n.acks.Add(1) - 1 // no process counts as far as the overflow of 64 bits
	if id > parser.MaxID {
		return 0, ErrAckIDExhausted
	}
	return id, nil
}

// Name returns the namespace name, or "" for a nil Namespace.
func (n *Namespace) Name() string {
	if n == nil {
		return ""
	}
	return n.name
}

// Middleware authenticates a socket before the namespace accepts it. It receives
// the raw credentials of the CONNECT packet: a JSON object, or nil when the client sent none.
// It must not modify them.
//
// An error rejects the client with a CONNECT_ERROR whose message is the text of the error,
// cut to 1 KiB, and with the data of a ConnectError. A Node client does not connect again by
// itself after that. OnError does not get the error, Hooks.ConnectEnd and its DEBUG record do.
//
// The context has the values of Socket.Context and ends with it, at the latest
// Options.ConnectTimeout after the first middleware started, or after the start of the CONNECT when a rule
// of Server.NamespaceFunc had to create the namespace. The client is then rejected with
// the text of the context error, and what the middleware returns later is ignored. It ends
// too when the client leaves or connects again before it is answered, and when the server
// shuts down; the client then gets no answer. The function has to return soon after the end
// of its context: until then it occupies one of the Options.MaxConcurrentConnects of the
// client connection and delays Server.Shutdown. A panic is not recovered.
//
// The socket is in no room until every middleware has accepted it. Socket.Join in a middleware
// takes effect then, together with the room of the socket ID.
type Middleware func(context.Context, *Socket, json.RawMessage) error

// Auth adapts a typed credentials handler to a Middleware without reflecting over
// the handler. A client that sent no credentials gives the zero T. Credentials that do not
// decode into T reject the client with the message "invalid credentials", without a call of
// h. Auth returns nil for a nil h.
func Auth[T any](h func(context.Context, *Socket, T) error) Middleware {
	if h == nil {
		return nil
	}
	return func(ctx context.Context, s *Socket, raw json.RawMessage) error {
		var credentials T
		if raw != nil && json.Unmarshal(raw, &credentials) != nil {
			return errInvalidCredentials
		}
		return h(ctx, s, credentials)
	}
}

// errInvalidCredentials is read by the client, whose own input the cause would repeat.
var errInvalidCredentials = errors.New("invalid credentials")

// Use adds m behind the middleware that the namespace has.
func (n *Namespace) Use(m Middleware) error {
	if m == nil {
		return errNilCallback
	}
	return n.register(func(c *callbacks) error {
		c.middleware = append(c.middleware, m)
		return nil
	})
}

// OnConnect registers the function that runs after the middleware has accepted a socket and
// before the client gets its CONNECT ack. An error rejects the client as a middleware does and
// goes to OnError, and ctx is the one that the middleware got. A second registration returns an
// error.
//
// The socket is in the room of its ID. What f sends waits behind the CONNECT ack, in order,
// and is discarded when f returns an error. The client therefore cannot answer while f runs:
// an acknowledgement that f waits for ends with ctx. ctx ends when f returns; Socket.Context
// lasts as long as the socket.
//
// The socket can end while f runs: at Options.ConnectTimeout, or because the client left.
// When f then returns nil, OnDisconnect follows, although the client was never connected.
func (n *Namespace) OnConnect(f func(ctx context.Context, s *Socket) error) error {
	if f == nil {
		return errNilCallback
	}
	return n.register(func(c *callbacks) error {
		if c.onConnect != nil {
			return errAlreadyRegistered
		}
		c.onConnect = f
		return nil
	})
}

// OnDisconnect registers the function that runs when a socket has ended. A second
// registration returns an error.
//
// It is the counterpart of OnConnect: it runs exactly once for each socket whose OnConnect
// returned nil or, on a namespace without OnConnect, that was connected. It does not run when
// a middleware or OnConnect returned an error. A client that was rejected at
// Options.ConnectTimeout gets it when OnConnect returns nil after that. It runs after every
// other callback and handler of the socket has returned; the events that have not started by
// then are discarded. The socket has left its rooms, which Socket.LastRooms returns, so Socket.Leave
// does nothing and Socket.Join returns ErrSocketClosed, and its context has ended; ctx has the values of
// Socket.Context and is not cancelled.
//
// The reason is one of "transport close", "transport error", "ping timeout", "parse error",
// "client namespace disconnect", "server namespace disconnect", "connect timeout", "server
// shutting down", "write buffer full" and "handler queue full".
//
// Server.Shutdown waits for f until its ctx ends; Server.Close does not.
func (n *Namespace) OnDisconnect(f func(ctx context.Context, s *Socket, reason string)) error {
	if f == nil {
		return errNilCallback
	}
	return n.register(func(c *callbacks) error {
		if c.onDisconnect != nil {
			return errAlreadyRegistered
		}
		c.onDisconnect = f
		return nil
	})
}

// OnError registers the function that gets the failures of the namespace that no caller gets. A
// second registration returns an error. These are:
//
//   - the error of an event handler or of the function of OnRaw, also when the client got an
//     acknowledgement;
//   - a payload that does not decode, an event without a handler, and a result that cannot be
//     sent;
//   - the error of OnConnect. When Options.ConnectTimeout passed before OnConnect returned, it is
//     called after that return, with the error of the context if OnConnect returned nil. It is
//     not called when the CONNECT ended without an answer, because the client left or the server
//     shut down, and OnConnect returned the error or the cause of its context for that reason.
//
// It is not called for the error of a middleware, for one that a method returns to its caller,
// nor for the end of a session: OnDisconnect gets the reason of that.
//
// s is never nil and can have ended. f runs after the answer to the client was queued, where the
// function runs that failed: for an event in the order of the events of the socket, before the
// next one starts; for OnConnect in its place, which OnConnect still holds in
// Options.MaxConcurrentConnects, and before OnDisconnect. ctx is that of the function that
// failed. The text of err can quote the payload of a client.
//
// The server logs a failure of an event at WARN, and at DEBUG when f gets it.
func (n *Namespace) OnError(f func(ctx context.Context, s *Socket, err error)) error {
	if f == nil {
		return errNilCallback
	}
	return n.register(func(c *callbacks) error {
		if c.onError != nil {
			return errAlreadyRegistered
		}
		c.onError = f
		return nil
	})
}

// OnRaw registers the function that gets the events for which no descriptor is registered,
// with the arguments as they arrived. It is called as the handler of a descriptor is
// (Event.Handle), in the same order. A second registration returns an error.
//
// The runtime does not acknowledge an event for which h returned nil: h does it with
// RawEvent.Ack, in the convention of the application. When h returns an error and has not
// answered, the client gets the error-first answer of a failed handler.
//
// Without h, an event that has no handler goes to OnError or the log, and a client that asked for an
// acknowledgement gets [{"code": "unknown_event", "message": "unknown event"}].
func (n *Namespace) OnRaw(h RawHandler) error {
	if h == nil {
		return errNilCallback
	}
	return n.register(func(*callbacks) error {
		if n.raw != nil {
			return errAlreadyRegistered
		}
		n.raw = h
		return nil
	})
}

// BroadcastResult reports what a broadcast achieved: LocalRecipients counts
// successful local enqueues after room union, deduplication and exclusions, without the
// recipients for which a volatile message was dropped, and
// Published records that the broker accepted the publication. Neither implies
// remote delivery or a client acknowledgement.
type BroadcastResult struct {
	LocalRecipients int
	Published       bool
}

// BroadcastOperator is an immutable selection builder: every method returns a
// modified copy and none performs I/O. Rooms are the union of the To rooms; an empty
// selection means every socket of the namespace. Event.EmitTo sends to the selection.
type BroadcastOperator struct {
	nsp    *Namespace
	rooms  []Room
	except []Room

	local, volatile bool
}

// To selects the sockets in any of rooms, or every socket of the namespace when there is none.
// A socket can be selected from the moment every middleware has accepted it; what is sent to
// it before it has its CONNECT ack waits behind the ack. An AdapterFactory must not broadcast
// on the namespace it receives, which has no adapter yet.
func (n *Namespace) To(rooms ...Room) BroadcastOperator {
	return BroadcastOperator{nsp: n, rooms: append([]Room(nil), rooms...)}
}

// Except excludes the sockets in any of rooms, including the automatic room named by
// a socket ID.
func (b BroadcastOperator) Except(rooms ...Room) BroadcastOperator {
	b.except = append(append([]Room(nil), b.except...), rooms...)
	return b
}

// Local restricts the broadcast to this server; a local broadcast never publishes.
func (b BroadcastOperator) Local() BroadcastOperator {
	b.local = true
	return b
}

// Volatile makes the broadcast volatile, for each recipient on its own: one whose client connection
// is not ready for the message does not get it, as Socket.Volatile describes, and the others do.
// BroadcastResult.LocalRecipients does not count it, and it is no error. An adapter of another module
// that does not know BroadcastFlags.Volatile delivers the message as any other.
func (b BroadcastOperator) Volatile() BroadcastOperator {
	b.volatile = true
	return b
}

// Hooks returns the observer hooks of the server that owns the namespace, for adapters in other
// modules: those of Options.Hooks and the ones that write the records of the server. The result
// is never nil and has every field set, so an adapter calls them without a test; those of a nil
// or zero Namespace do nothing. It is shared: the caller must not modify it.
//
// An adapter with a broker calls AdapterPublishStart and AdapterPublishEnd around each message
// that it publishes and AdapterReceiveStart and AdapterReceiveEnd around each that it receives,
// its decoding and local delivery included. The End hook gets the context that the Start hook
// returned, the error and the time between the two calls. The adapter holds no lock during
// these calls. The other hooks are called by the server.
func (n *Namespace) Hooks() *Hooks {
	if n == nil || n.srv == nil {
		return silentHooks()
	}
	return n.srv.hooks
}

// LocalSockets returns the seam an adapter uses to reach the sockets of this server,
// for adapters in other modules. It is never nil for a namespace that Server.Namespace
// creates, from the call of the adapter factory on, and nil for a nil or zero Namespace.
// It reaches the sockets that every middleware has accepted and that have not ended. The value
// also implements LocalCommander and VolatileDeliverer.
func (n *Namespace) LocalSockets() LocalSockets {
	if n == nil {
		return nil
	}
	return n.local
}

// Logger returns the logger of the server that owns the namespace, for the records of an
// adapter or of another extension; Options.Logger says how the server selects it. It passes
// through logger.Wrap, so logger.Level applies to those records too, and an AdapterFactory can
// use it on the namespace it receives. The namespace is not among its attributes. Logger
// returns nil only for a nil or zero Namespace, which has no server.
func (n *Namespace) Logger() *slog.Logger {
	if n == nil || n.srv == nil {
		return nil
	}
	return n.srv.log
}
