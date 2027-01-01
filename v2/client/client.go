package client

import (
	"context"
	"log/slog"
	"sync"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	engineclient "github.com/sshaplygin/go-socket.io/v2/engineio/client"
	"github.com/sshaplygin/go-socket.io/v2/internal/sio"
	"github.com/sshaplygin/go-socket.io/v2/logger"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// Client is a connection to a Socket.IO server. Its methods act on one namespace, that of the
// address of New, except Close and those that begin with OnReconnect; Socket gives the others. New
// returns one; the zero value is not usable. Its methods are safe for concurrent use, also in the
// callbacks, the handlers and the log handler. It implements socketio.ClientRegistration, so event
// descriptors register handlers on it and emit to it.
type Client struct {
	options *options
	dialer  engineclient.Dialer
	url     string // for the dialer: with the query, so for no log
	log     *slog.Logger
	base    *Socket // of the namespace of the address

	// mu guards everything that changes, the sockets, connections and the session included, so a
	// change of the state is one step. The lock of a queue is taken under it, and nothing else.
	// No code of the application, dial, close of a connection or wait for a channel is under it.
	mu      sync.Mutex
	sockets map[string]*Socket // by namespace
	last    *Socket            // of the list that begins with base (Socket.after)
	out     sio.Queue          // of the open session, or of the next one
	ses     *session           // the open one, nil without
	link    *link              // the dial or the reconnection that runs, nil without
	ends    int                // times that the ctx of a connection of any socket has ended (Socket.post)

	observers observers
	// turn has room for one: a reconnection that has begun has its element until its last callback
	// has returned, so the callbacks of two do not overlap.
	turn chan struct{}
}

var _ socketio.ClientRegistration = (*Client)(nil)

// New returns a client for addr, "http://host:port/namespace" or the same with https, and dials
// nothing. A path of "/" or none is the default namespace. The query of addr goes with every
// request, as that of WithQuery.
//
// It returns ErrEmptyAddr for an empty address, and an error for one that does not parse, whose
// text can have the credentials in it, for a path that cannot be the name of a namespace, for a
// WithAuth that is no JSON object or is larger than WithMaxMessageSize, whose text does not have
// the payload, and for a WithTransports without a transport.
func New(addr string, opts ...Option) (*Client, error) {
	if addr == "" {
		return nil, ErrEmptyAddr
	}
	o, err := resolve(opts)
	if err != nil {
		return nil, err
	}
	endpoint, namespace, err := o.address(addr)
	if err != nil {
		return nil, err
	}
	c := &Client{
		options: o,
		dialer:  engineclient.Dialer{Transports: o.transports, Logger: o.logger},
		url:     endpoint,
		log:     logger.Wrap(o.logger),
		out:     sio.NewQueue(o.writeBufferSize, o.queueBytes),
		turn:    make(chan struct{}, 1),
	}
	c.base = c.newSocket(namespace, o.auth)
	if c.base.invalid != nil {
		return nil, c.base.invalid
	}
	c.sockets, c.last = map[string]*Socket{namespace: c.base}, c.base
	return c, nil
}

// Connect connects the client and returns nil once the server has acknowledged the CONNECT.
// OnConnect runs after that, at the same time as the caller. On a connected client Connect returns
// nil and does nothing. Calls that wait at the same time share one attempt and its result.
//
// During a reconnection Connect does not dial and does not shorten the delay. It waits for the
// reconnection and returns nil after its CONNECT ack. When ctx ends first, the reconnection goes on
// without the call, and WithTimeout does not bound the wait. In the callbacks of
// OnReconnectAttempt, OnReconnect and OnReconnectError, for which the reconnection waits, it
// therefore returns only when its ctx ends or the client is closed.
//
// With other namespaces (Socket), Connect uses the session, the dial or the reconnection that runs
// for them, and only the error of a dial ends them too: Socket.Connect has the rules.
//
// The error is that of ctx when ctx ends first, ErrConnectTimeout after WithTimeout, a
// *socketio.ConnectError with the message and the data of a server that rejects the client, that
// of the dial, whose text can have the address with its query, or one that matches
// socketio.ErrSocketClosed when Close, a DISCONNECT, the loss of the session or the last attempt of a
// reconnection came before the ack. An attempt goes on while one call waits for it. With its error
// the client has ended, what was emitted for it is discarded, and nobody dials again until the next
// Connect. The Node client dials again after a first dial that fails.
//
// A ctx that ends after Connect has returned has no effect. Connect waits neither for a connection
// that Close still drains nor for a callback that still runs, so callbacks and handlers can call
// it.
func (c *Client) Connect(ctx context.Context) error { return c.base.Connect(ctx) }

// Close ends the client with all its namespaces: it sends each that is connected a DISCONNECT
// behind what is queued and then closes the connection, and it ends an attempt of Connect and a
// reconnection. Socket.Disconnect ends one namespace. Before it returns, the client is no longer
// connected and the ctx of its callbacks and handlers is done. An event that has not started is
// discarded, and a pending EmitWithAck returns an error that matches socketio.ErrSocketClosed.
// OnDisconnect gets "client namespace disconnect".
//
// Close waits for nothing: the queue is written in the background, within WithCloseTimeout and
// the ping timeout of the server, and OnDisconnect can run after the return. A program that exits
// right after Close can lose its last messages, and a Node server drops an event that arrives
// together with the DISCONNECT. A program that needs its last event handled waits for an
// acknowledgement first.
//
// Once a namespace has had a Connect, Close also ends the sockets that have had none: what was emitted
// for them is discarded, and a pending EmitWithAck returns.
//
// On a client that has ended, Close has these effects only: it discards the events that have not
// started, also those that arrived before a DISCONNECT of the server or the loss of the session, and it
// ends the sockets that have had no Connect.
//
// It returns nil. It has no effect on a client without any Connect.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	begun := false
	for s := c.base; s != nil; s = s.after {
		begun = begun || s.state != fresh
	}
	c.shut(socketio.ErrSocketClosed, socketio.DisconnectReasonClientDisconnect, true)
	for s := c.base; s != nil && begun; s = s.after {
		s.discardAll()                            // also of a socket that had ended before
		s.end(socketio.ErrSocketClosed, "", true) // no effect on those that shut has ended
	}
	return nil
}

// Connected reports whether the server has acknowledged the CONNECT and the connection has not
// ended since. In OnDisconnect it is false, unless another connection has followed.
func (c *Client) Connected() bool { return c.ID() != "" }

// ID returns the socket ID that the server gave to the connection, or "" while the client is not
// connected. Each connection has another one. It is not the session ID of the log records.
func (c *Client) ID() socketio.SocketID { return c.base.ID() }

// OnConnect sets the function that runs after each CONNECT ack, that of a reconnection too; nil
// removes it. A later call replaces the function of an earlier one, here and in the other setters,
// which can be called at any time: the client reads each function when it is due. A connection that
// has ended before its turn came, because an earlier callback or handler blocked, still gets its calls,
// unless the server has acknowledged the next CONNECT by then: OnConnect and OnDisconnect do not run
// for it, and its events are discarded.
//
// Events of the server that arrive meanwhile wait until f has returned. An error of f goes to
// OnError and ends the namespace as Socket.Disconnect does, without OnDisconnect and without a
// reconnection. When the connection has ended while f ran, or its session can send nothing any more
// (SendPacket), an error of f ends nothing. OnDisconnect does not run for that connection, and OnError
// does not get an error that matches that of ctx or socketio.ErrSocketClosed. A lost session is followed
// by a reconnection as always. In the second case the client is connected until that session ends and
// handles no event of that connection; a DISCONNECT that the server sent before ends the client then,
// without a call of OnDisconnect, and so does the loss with WithReconnection(false).
func (c *Client) OnConnect(f func(ctx context.Context, cl *Client) error) {
	if f == nil {
		c.base.OnConnect(nil)
		return
	}
	c.base.OnConnect(func(ctx context.Context, _ *Socket) error { return f(ctx, c) })
}

// OnDisconnect sets the function that runs once after the end of each connection whose OnConnect
// returned nil, or that found no OnConnect; nil removes it. OnConnect names the connections that go
// without. ctx is not done. reason is one of the
// socketio.DisconnectReason constants: "server namespace disconnect" for a DISCONNECT of the
// server, "client namespace disconnect" for Close, "transport close", "transport error" or "ping
// timeout" for a lost session, and "parse error", "write buffer full" or "handler queue full" for
// one that the client has given up. After the last six a client with reconnection reconnects.
func (c *Client) OnDisconnect(f func(ctx context.Context, cl *Client, reason string)) {
	if f == nil {
		c.base.OnDisconnect(nil)
		return
	}
	c.base.OnDisconnect(func(ctx context.Context, _ *Socket, reason string) { f(ctx, c, reason) })
}

// OnError sets the function that gets the errors that no caller gets; nil removes it. These are the
// errors of event handlers and of OnConnect, an event that has no handler or does not decode, and a
// result that cannot be encoded. It also gets the *socketio.ConnectError of a rejection, which
// Connect returns too. ctx is that of the connection, so after a rejection and an error of
// OnConnect it is done. The end of a session is no error (OnDisconnect), and a dial of a
// reconnection that fails goes to OnReconnectError. An error is logged at DEBUG when this function or
// Connect gets it, and at WARN otherwise. A rejection that waits behind a callback that blocks is
// dropped without a call and a record when the server answers the next CONNECT meanwhile.
func (c *Client) OnError(f func(ctx context.Context, cl *Client, err error)) {
	if f == nil {
		c.base.OnError(nil)
		return
	}
	c.base.OnError(func(ctx context.Context, _ *Socket, err error) { f(ctx, c, err) })
}

// RegisterEvent implements socketio.ClientRegistration. It registers h for the event called name,
// in every state of the client; an event that arrived before and has not started gets it too. It
// returns an error for a nil h and for a name that has a handler. Applications use
// socketio.Event.HandleClient and socketio.AckEvent.HandleClient, which decode the arguments and
// answer; an h of RegisterEvent gets them as they arrived, with the offset that a server with
// connection state recovery appends, and answers itself with RawEvent.Ack.
//
// The Endpoint that h gets is c, also when the connection of the event has ended, so what it emits
// goes to the connection of that time. RawEvent.Ack belongs to the connection of the event: once that
// has ended, or its session can send nothing any more, Respond returns an error that matches
// socketio.ErrSocketClosed.
func (c *Client) RegisterEvent(name string, h socketio.ClientRawHandler) error {
	if h == nil {
		return errNilHandler
	}
	return c.base.RegisterEvent(name, func(ctx context.Context, _ socketio.Endpoint, e socketio.RawEvent) error { return h(ctx, c, e) })
}

// SendPacket implements socketio.Endpoint. It accepts an EVENT without an acknowledgement ID and
// sends it to the namespace of the client, whatever p.Namespace is; any other packet is
// parser.ErrInvalid. A nil error means that the packet is queued, not that the server has
// received it. Before the CONNECT ack, that of a reconnection too, the packet waits behind it. What is
// queued when a session is lost is lost with it.
//
// A session can learn that it sends nothing any more before it ends: over polling, a request to send
// that fails leaves 1 s at most for the answer to the poll in flight. Until that end the client is
// connected, and a packet waits for the next CONNECT ack, as during a reconnection. The ctx of the
// connection is done by then, so a packet with that ctx is refused. When the server has disconnected
// the client in that answer, or the client does not reconnect, the packets that wait are discarded.
//
// The error matches socketio.ErrSocketClosed once the client has ended, and the error of ctx when
// ctx has ended. socketio.ErrMessageTooLarge and socketio.ErrTooManyAttachments report a packet
// past the limits, and the client goes on. socketio.ErrWriteBufferFull reports one that finds the
// queue full; on a connected client whose session can send it ends the session
// (WithWriteBufferSize).
func (c *Client) SendPacket(ctx context.Context, p parser.Packet) error {
	return c.base.SendPacket(ctx, p)
}

// RequestAck implements socketio.Endpoint. It sends p as SendPacket does, with an acknowledgement
// ID of its own, and waits for the answer of the server.
//
// Besides the errors of SendPacket, the error matches socketio.ErrTooManyPendingAcks when 128
// requests wait already. The wait ends with socketio.ErrAckTimeout after 30 s,
// socketio.ErrSocketClosed when the connection ends, or the error of ctx. A request that ends
// before the CONNECT ack is not sent. An answer that arrives later is dropped.
func (c *Client) RequestAck(ctx context.Context, p parser.Packet) (parser.Arguments, error) {
	return c.base.RequestAck(ctx, p)
}

// Volatile is Socket.Volatile for the namespace of the client.
func (c *Client) Volatile() socketio.Endpoint { return c.base.Volatile() }
