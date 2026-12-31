package engineio

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/url"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
	"github.com/sshaplygin/go-socket.io/v2/engineio/session"
)

// Conn is connection by client session
type Conn interface {
	ID() string
	// NextReader returns the next message. It also processes the Engine.IO control
	// packets that arrive before it (PING, PONG, CLOSE, NOOP), and that happens only
	// while a NextReader call is running: no goroutine of the connection reads for the
	// application. The application must therefore have one reader that keeps calling
	// NextReader, closes each returned reader promptly and does not run user code
	// between the calls; the Socket.IO server and client are such readers. A reader that
	// stalls lets the heartbeat expire, and the connection then ends with reason "ping
	// timeout": on the client after pingInterval + pingTimeout, on the server when NextReader
	// has taken no PONG within pingTimeout of a PING. The first other packet that it takes in
	// that time starts pingTimeout again, once for each PING, and so does an upgrade.
	NextReader() (frame.Type, io.ReadCloser, error)
	NextWriter(fType frame.Type) (io.WriteCloser, error)
	Close() error
	URL() url.URL
	LocalAddr() net.Addr
	RemoteAddr() net.Addr
	RemoteHeader() http.Header
	// SetContext sets the value that Context returns, nil until then. The two must not be called
	// at the same time.
	SetContext(v interface{})
	Context() interface{}
}

// BatchWriter is an optional interface of a Conn, which the connections of Server implement.
// It lets one goroutine send all the messages it has queued in one polling response, where
// NextWriter sends one message per poll.
type BatchWriter interface {
	// WriteBatch waits until the client polls, calls take once and sends the messages that
	// take returns, in order and with no other message between them, in the response to that
	// poll. It returns once they are written. take runs while the poll waits, so it must not
	// block; it may return no messages. Their Data must not change until WriteBatch returns;
	// then the caller can reuse it, whatever the result.
	//
	// On a transport that sends each message on its own, as websocket does, WriteBatch
	// returns errors.ErrUnsupported itself and does not call take; the caller then uses
	// NextWriter. That does not change for the rest of the connection.
	//
	// It returns the number of messages written. When that is less than the number of
	// messages taken, the error is the one that the writer of the first message not written
	// would have returned, and WriteBatch sends none of the messages from that one on. The
	// client can have received more than n messages only when the session ended during the write
	// of the response: a part of them when the write failed, or all when the session was closed,
	// because WriteBatch then returns without the result of the write, as a writer does.
	//
	// Every packet must be of type MESSAGE; another type, the zero value included, gives an
	// error that matches payload.ErrInvalidPayload. A message that the transport cannot carry,
	// such as text that is not valid UTF-8, gives the error of a writer. Neither ends the
	// session: the caller can go on with the messages after it.
	//
	// An upgrade to another transport is no error: the messages that were not written before it
	// are sent on the new transport, one after another, where a message of another goroutine can
	// come between them, as between two NextWriter calls.
	WriteBatch(take func() []payload.Packet) (n int, err error)
}

// HandshakeRequest is a copy of the HTTP request that opened a session: its URL, header,
// Host, remote address and TLS state.
type HandshakeRequest = session.HandshakeRequest

// Lifecycle is an optional interface of a Conn, which the connections of Server implement.
// It ties an owner of the connection, such as the Socket.IO server, to the request that
// opened the session and to the reason of its end. Its methods may be called concurrently,
// from ConnInitorFunc on.
type Lifecycle interface {
	// LifetimeContext returns a context with the values of the context of the handshake
	// request, such as those of a middleware, and those that the HandshakeStart and
	// SessionOpen hooks added, and without its deadline and cancellation. Once
	// Accept has returned the Conn, every call returns the same context, after an upgrade
	// too. It is never cancelled, also not by the end of the session: the owner derives a
	// cancellable context from it.
	LifetimeContext() context.Context

	// CloseReason returns the first cause of the end of the session, or "" while there is
	// none: one of the CloseReason constants or the reason of CloseWithReason or
	// SetCloseReason. It is set once one of them or Close has been called or NextReader has
	// failed, never changes, and is the reason in the "engineio: session close" record. A
	// failed write sets it too, before the session has closed.
	CloseReason() string

	// CloseWithReason closes the session as Close does, for reason. A cause that came first
	// stays the reason. An empty reason is that of Close, "forced close".
	CloseWithReason(reason string) error

	// SetCloseReason sets the reason of an end that the owner has decided and carries out
	// later with Close, for example once its last messages are written. It closes nothing. A
	// cause that came first stays the reason, and so does this one against what the peer or
	// the heartbeat does until Close. An empty reason is ignored.
	SetCloseReason(reason string)

	// HandshakeRequest returns a copy of the request that opened the session, taken before
	// Accept returns the session. An upgrade does not change it, while URL and RemoteHeader
	// of the Conn follow the current transport. The caller must not modify what it refers to.
	HandshakeRequest() HandshakeRequest
}
