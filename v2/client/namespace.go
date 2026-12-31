package client

import (
	"context"
	"encoding/json"
	"fmt"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/internal/sio"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

var _ socketio.ClientRegistration = (*Socket)(nil)

// Socket returns the socket of the client in the namespace name, always the same one for a name. A
// missing leading slash is added, so "chat" and "/chat" are one namespace, and "" is "/". It sends
// nothing: Socket.Connect connects the namespace, over the session of the client. The client keeps
// every socket as long as it lives.
//
// What is emitted on a socket that has had no Connect waits for one, and takes its part of the bound of
// WithWriteBufferSize, which is one for all namespaces, until then. A reconnection does not free it.
// When it takes all of the bound, the next message of a connected namespace whose session can send
// ends the session with "write buffer full", and so does the first one after each reconnection. A Connect of that socket
// sends what waits, and Client.Close discards it.
//
// The socket of the namespace in the address of New is the one on which the methods of Client act:
// both set the same callbacks and handlers.
//
// A name that no namespace can have, such as one with a comma, gives a socket whose Connect returns
// an error.
func (c *Client) Socket(name string) *Socket {
	name = sio.NamespaceName(name)
	c.mu.Lock()
	s := c.sockets[name]
	c.mu.Unlock()
	if s != nil {
		return s
	}
	created := c.newSocket(name, nil)
	c.mu.Lock()
	defer c.mu.Unlock()
	if s = c.sockets[name]; s != nil { // another call was faster
		return s
	}
	c.sockets[name] = created
	c.last.after, c.last = created, created
	return created
}

// newSocket returns a socket that is not one of the client yet.
func (c *Client) newSocket(name string, auth json.RawMessage) *Socket {
	s := &Socket{c: c, name: name, handlers: make(map[string]socketio.ClientRawHandler)}
	if s.hello, s.invalid = c.options.connectPacket(name, auth); s.invalid == nil {
		s.farewell, s.invalid = sio.Encode(parser.Packet{Type: parser.Disconnect, Namespace: name}, c.options.limits, c.options.limits.MaxEventBytes)
	}
	return s
}

// Name returns the name of the namespace, with its leading slash.
func (s *Socket) Name() string { return s.name }

// ID returns the socket ID that the server gave to the connection of the namespace, or "" while it
// is not connected. Each namespace, and each connection of it, has another one.
func (s *Socket) ID() socketio.SocketID {
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	if s.state != connected {
		return ""
	}
	return s.conn.id
}

// Connected reports whether the server has acknowledged the CONNECT of the namespace and its
// connection has not ended since. In OnDisconnect it is false, unless another connection has
// followed.
func (s *Socket) Connected() bool { return s.ID() != "" }

// SetAuth sets the payload of the next CONNECT of the namespace, a JSON object, and of those of its
// reconnections; an empty value sends none, which is the default. For the namespace of the address
// of New it replaces that of WithAuth, which no other namespace gets. It has no effect on a CONNECT
// that is sent. The value is copied, and no log gets it.
//
// A value that is no JSON object or is larger than WithMaxMessageSize is not sent: a Connect after
// it returns an error, whose text does not have the value. When SetAuth comes later than Connect, or
// while the client reconnects, the socket ends in place of its next CONNECT, and OnError gets that
// error.
func (s *Socket) SetAuth(auth json.RawMessage) {
	hello, err := s.c.options.connectPacket(s.name, auth)
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	s.hello, s.invalid = hello, err
}

// Disconnect ends the socket: it sends a DISCONNECT behind what is queued when the namespace is
// connected, and nothing otherwise, and a Connect that waits returns an error that matches
// socketio.ErrSocketClosed. The other namespaces go on. When none of them is connected or to be
// connected, it ends the session too, as Client.Close does.
//
// It returns nil and waits for nothing. Before it returns, the socket is no longer connected and the
// ctx of its callbacks and handlers is done. An event that has not started is discarded, a pending
// EmitWithAck returns an error that matches socketio.ErrSocketClosed, and OnDisconnect gets "client
// namespace disconnect", maybe after the return. On a socket that has never connected, or that has
// ended, it has no effect.
//
// A packet does not say to which connection it belongs. So an event that the server sent before it
// had read the DISCONNECT goes to the next connection when Connect follows at once, as in the Node
// client, and a Node server can then close the session, after which all namespaces connect again.
func (s *Socket) Disconnect() error {
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	s.quit(socketio.ErrSocketClosed, socketio.DisconnectReasonClientDisconnect, true)
	return nil
}

// OnConnect sets the function that runs after each CONNECT ack of the namespace, as
// Client.OnConnect does. An error of f goes to OnError and ends the socket as Disconnect does,
// without OnDisconnect, unless the connection has ended meanwhile or its session can send nothing
// any more: Client.OnConnect has the rule.
func (s *Socket) OnConnect(f func(ctx context.Context, s *Socket) error) {
	s.set(func(calls *callbacks) { calls.onConnect = f })
}

// OnDisconnect sets the function that runs once after the end of each connection of the namespace,
// as Client.OnDisconnect does. reason is "client namespace disconnect" for Disconnect and
// Client.Close, and "server namespace disconnect" for a DISCONNECT of the server. The loss of the
// session ends the connection of every namespace with the same reason, and all of them reconnect.
func (s *Socket) OnDisconnect(f func(ctx context.Context, s *Socket, reason string)) {
	s.set(func(calls *callbacks) { calls.onDisconnect = f })
}

// OnError sets the function that gets the errors of the namespace that no caller gets, those that
// Client.OnError lists.
func (s *Socket) OnError(f func(ctx context.Context, s *Socket, err error)) {
	s.set(func(calls *callbacks) { calls.onError = f })
}

func (s *Socket) set(change func(*callbacks)) {
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	change(&s.calls)
}

// RegisterEvent implements socketio.ClientRegistration as Client.RegisterEvent does, for the events
// of the namespace. The Endpoint that h gets is s.
func (s *Socket) RegisterEvent(name string, h socketio.ClientRawHandler) error {
	if h == nil {
		return errNilHandler
	}
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	if s.handlers[name] != nil {
		return fmt.Errorf("%w for the event %q", errAlreadyRegistered, name)
	}
	s.handlers[name] = h
	return nil
}

// SendPacket implements socketio.Endpoint as Client.SendPacket does, for the namespace. What is sent
// before the CONNECT ack waits for it, and is discarded when the socket ends. The bound of
// WithWriteBufferSize is one for all namespaces of the client, what waits in them included.
func (s *Socket) SendPacket(ctx context.Context, p parser.Packet) error {
	return s.send(ctx, p, false)
}

// RequestAck implements socketio.Endpoint as Client.RequestAck does, for the namespace. Each
// namespace can have 128 requests that wait.
func (s *Socket) RequestAck(ctx context.Context, p parser.Packet) (parser.Arguments, error) {
	return s.request(ctx, p, false)
}

// volatileSocket is the Endpoint that Socket.Volatile returns.
type volatileSocket struct{ s *Socket }

// Volatile returns an Endpoint of the socket for messages that are worth nothing when they are late,
// such as a position that the next one replaces. It drops a message unless the client can write it
// at once: the namespace is connected, and no message of any namespace waits or is being written.
// So nothing that is emitted without a connection arrives later, and a volatile message never
// causes socketio.ErrWriteBufferFull. One that does not fit beside the messages that wait for a
// CONNECT ack is dropped too.
//
// A message that is dropped is no error: Emit and SendPacket return nil. EmitWithAck and RequestAck
// return an error that matches socketio.ErrVolatileDropped at once, because no answer can come. The
// other errors are those of the socket, socketio.ErrSocketClosed after its end included.
//
// Node's client looks only at its transport: it keeps a volatile message of a namespace that is not
// connected and sends it after the CONNECT ack when the transport can write.
func (s *Socket) Volatile() socketio.Endpoint { return volatileSocket{s} }

// SendPacket implements socketio.Endpoint.
func (v volatileSocket) SendPacket(ctx context.Context, p parser.Packet) error {
	return v.s.send(ctx, p, true)
}

// RequestAck implements socketio.Endpoint.
func (v volatileSocket) RequestAck(ctx context.Context, p parser.Packet) (parser.Arguments, error) {
	return v.s.request(ctx, p, true)
}
