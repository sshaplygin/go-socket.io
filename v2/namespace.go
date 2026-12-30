package socketio

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"

	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// Namespace is a Socket.IO namespace. Server.Namespace is the only call that creates
// one, and the server owns its adapter: Server.Shutdown or Server.Close closes it. Its
// methods are safe for concurrent use.
//
// For each client that connects, the server creates a Socket and runs the middleware of Use
// in the order of registration and then the function of OnConnect. When all return nil, the
// client gets the CONNECT ack; the first error rejects it with a CONNECT_ERROR. They run on
// a goroutine of their own, at most Options.MaxConcurrentConnects of them for one client
// connection, within Options.ConnectTimeout.
//
// Use, OnConnect and OnDisconnect can be called at any time, also by the AdapterFactory on
// the namespace it receives. A registration applies to the sockets whose middleware starts
// after it returned. They return an error for a nil function, and one that matches
// ErrNamespaceClosed once Shutdown or Close of the server has begun.
type Namespace struct {
	srv     *Server // nil only in the zero Namespace
	name    string
	local   LocalSockets // nil only in the zero Namespace
	adapter Adapter      // set before the namespace is registered

	mu    sync.Mutex // see session for the lock order
	calls callbacks
}

// callbacks are the functions that the application has registered on a namespace. A socket
// has a copy.
type callbacks struct {
	middleware   []Middleware // only ever appended to, so the copies can share it
	onConnect    func(context.Context, *Socket) error
	onDisconnect func(context.Context, *Socket, string)
}

var (
	errNilCallback       = errors.New("socketio: nil function")
	errAlreadyRegistered = errors.New("socketio: a function is already registered")
)

// register calls set under the lock, unless shutdown has begun.
func (n *Namespace) register(set func(*callbacks) error) error {
	if n == nil || n.srv == nil || n.srv.ending() {
		return ErrNamespaceClosed
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	return set(&n.calls)
}

func (n *Namespace) callbacks() callbacks {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.calls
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
// cut to 1 KiB. A Node client does not connect again by itself after that.
//
// The context has the values of Socket.Context and ends with it, at the latest
// Options.ConnectTimeout after the first middleware started. The client is then rejected with
// the text of the context error, and what the middleware returns later is ignored. It ends
// too when the client leaves or connects again before it is answered, and when the server
// shuts down; the client then gets no answer. The function has to return soon after the end
// of its context: until then it occupies one of the Options.MaxConcurrentConnects of the
// client connection and delays Server.Shutdown. A panic is not recovered.
//
// The socket is in no room until every middleware has accepted it.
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
// before the client gets its CONNECT ack. An error rejects the client as a middleware does,
// and ctx is the one that the middleware got. A second registration returns an error.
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
// other callback of the socket has returned. The socket has left its rooms, and its context
// has ended; ctx has the values of Socket.Context and is not cancelled.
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

// OnRaw registers the raw event handler of the namespace. The skeleton always
// returns ErrNotImplemented.
func (*Namespace) OnRaw(RawHandler) error { return ErrNotImplemented }

// BroadcastResult reports what a broadcast achieved: LocalRecipients counts
// successful local enqueues after room union, deduplication and exclusions, and
// Published records that the broker accepted the publication. Neither implies
// remote delivery or a client acknowledgement.
type BroadcastResult struct {
	LocalRecipients int
	Published       bool
}

// BroadcastOperator is an immutable selection builder: every method returns a
// modified copy and none performs I/O. Rooms are the union of the To rooms; an empty
// selection means every socket of the namespace.
type BroadcastOperator struct {
	rooms  []Room
	except []Room
	local  bool
}

// To selects the sockets in any of rooms.
func (*Namespace) To(rooms ...Room) BroadcastOperator {
	return BroadcastOperator{rooms: append([]Room(nil), rooms...)}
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

// Hooks returns the observer hooks of the server that owns the namespace, for
// adapters in other modules. It returns nil for every Namespace, also one that a server
// with Options.Hooks created, until the server fires hooks (roadmap 2.4S); it will then
// return a nil-safe wrapper.
func (*Namespace) Hooks() *Hooks { return nil }

// LocalSockets returns the seam an adapter uses to reach the sockets of this server,
// for adapters in other modules. It is never nil for a namespace that Server.Namespace
// creates, from the call of the adapter factory on, and nil for a nil or zero Namespace.
// It does not reach the connected sockets yet (roadmap 2.3S): Deliver returns
// ErrSocketClosed and Snapshot false for every ID, as for a socket that is gone.
func (n *Namespace) LocalSockets() LocalSockets {
	if n == nil {
		return nil
	}
	return n.local
}

// noSockets is the LocalSockets of a namespace until roadmap 2.3S connects it to the sockets.
type noSockets struct{}

func (noSockets) Deliver(context.Context, SocketID, parser.Packet) error { return ErrSocketClosed }

func (noSockets) Snapshot(SocketID) (RemoteSocket, bool) { return RemoteSocket{}, false }

// Logger returns the instance logger of the server that owns the namespace, for
// adapter and contrib diagnostics. It returns nil for every Namespace, also one that a
// server created, until the server resolves its logger (roadmap 2D-R): a caller tests it
// before use.
func (*Namespace) Logger() *slog.Logger { return nil }
