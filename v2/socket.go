package socketio

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// Room names a set of sockets of one namespace.
type Room string

// SocketID identifies a socket. It aliases Room because every socket is
// automatically in the room named by its ID, so the ID can select that room, as in
// nsp.To("room").Except(s.ID()). The alias is part of the contract: SocketID and Room
// are the same type and cannot be separated later without a breaking change.
type SocketID = Room

// Socket is one client's connection to one namespace. It implements Endpoint. Its methods
// are safe for concurrent use. A nil or zero Socket behaves as one that has ended.
//
// A Socket exists from the start of its middleware until its one end, and does not connect
// again: the next CONNECT of the client creates another Socket. Every callback gets the same
// *Socket. What is sent before the client has the CONNECT ack waits behind it, and is
// discarded when the client is rejected or leaves before.
type Socket struct {
	id      SocketID
	nsp     *Namespace // nil only in the zero Socket, as ses, ctx and cancel
	ses     *session
	auth    json.RawMessage // of the CONNECT, nil without one
	calls   callbacks       // registered when the CONNECT task started
	created time.Time
	ctx     context.Context
	cancel  context.CancelFunc

	// mu orders the CONNECT ack, the packets sent and the DISCONNECT in the queue of the
	// session, and every change of the membership in the adapter with the end of the socket.
	// It is the outermost lock (session).
	//
	// The CONNECT is pending until the socket is acked or has ended, whichever comes first;
	// an acked socket ends later.
	mu        sync.Mutex
	joined    bool // the middleware has passed: the socket is in the adapter
	acked     bool // the CONNECT ack was queued
	ended     bool
	reason    string  // of the end
	leaving   leaving // written only while the CONNECT is pending
	held      []group // sent while the CONNECT is pending, in order
	kept      int     // groups reserved in the queue of the session: the answer and held
	keptBytes int     // of these groups
}

var _ Endpoint = (*Socket)(nil)

func newSocket(n *Namespace, ses *session, auth json.RawMessage) *Socket {
	s := &Socket{id: newSocketID(), nsp: n, ses: ses, auth: auth, calls: n.callbacks(), created: time.Now()}
	s.ctx, s.cancel = context.WithCancel(ses.ctx)
	return s
}

// newSocketID returns 20 random characters of 6 bits, as Node.
func newSocketID() SocketID {
	var b [15]byte
	_, _ = rand.Read(b[:]) // never fails
	return SocketID(base64.RawURLEncoding.EncodeToString(b[:]))
}

// ID returns the socket ID, or "" for a nil Socket.
func (s *Socket) ID() SocketID {
	if s == nil {
		return ""
	}
	return s.id
}

// Context returns the lifecycle context of the socket. It has the values of the context of
// the HTTP request that opened the session, not its deadline or cancellation, and is
// cancelled once, when the socket ends. The context of a nil or zero Socket is cancelled.
func (s *Socket) Context() context.Context {
	if s == nil || s.ctx == nil {
		return endedContext
	}
	return s.ctx
}

// endedContext is the context of a nil or zero Socket.
var endedContext = func() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}()

// Connected reports whether the socket has not ended: s.Context().Err() == nil. It is true in
// a middleware and in OnConnect, before the client knows that it is connected.
func (s *Socket) Connected() bool { return s.Context().Err() == nil }

// end ends the socket for reason without telling the client. When it returns, the socket has
// ended, also when another goroutine did it. It reports whether this call did. The caller
// holds no lock.
func (s *Socket) end(reason string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return false
	}
	s.finish(reason, nil)
	return true
}

// finish ends the socket for reason, or for that of its session when the session has begun to
// end, because the first cause wins. It is the only function that ends one: it removes the
// socket from the adapter, cancels its context, discards what waits behind a pending CONNECT,
// frees the namespace on the session and queues farewell, if any, behind the packets that
// the socket has sent. An acked socket then runs its OnDisconnect on its worker; for a
// pending one the CONNECT task does it (Socket.callback). mu is held and the socket has not
// ended.
func (s *Socket) finish(reason string, farewell *group) {
	if first := s.ses.endReason(); first != "" {
		reason = first
	}
	s.ended, s.reason = true, reason
	if s.joined {
		s.nsp.adapter.DelAll(s.id)
	}
	s.cancel()
	s.held = nil
	works := s.acked && s.calls.onDisconnect != nil
	if works {
		s.nsp.srv.userCode.enter()
	}
	// session.endSockets takes the absence of s for its end, and Shutdown then waits for the
	// callbacks that are counted.
	s.ses.release(s, farewell)
	if works {
		go s.work()
	}
}

// farewell returns the DISCONNECT for the client.
func (s *Socket) farewell() *group {
	g := encodeControl(parser.Disconnect, s.nsp.name, nil)
	return &g
}

// receive takes an EVENT or ACK for the socket. It runs on the reader. One that arrives while
// the CONNECT is pending is dropped.
func (s *Socket) receive(p parser.Packet) { s.ses.dropped(p) }

// Disconnect ends the socket: it queues a DISCONNECT behind the packets already sent and
// leaves the Engine.IO session and its other sockets open. The client does not reconnect to
// the namespace by itself. Before Disconnect returns, the context of the socket is cancelled
// and the socket has left its rooms. It does not wait for OnDisconnect. A full outbound queue
// does not hinder it. It is idempotent and returns nil, also for a socket that has ended.
//
// Until the client has its CONNECT ack, a call from any goroutine is recorded and returns
// nil, and the socket goes on until the running middleware or OnConnect returns. After a
// middleware no other callback starts, and the client gets a CONNECT_ERROR with the text of
// ErrSocketClosed. After an OnConnect that returned nil the client gets the CONNECT ack, the
// packets already sent and the DISCONNECT, and OnDisconnect runs. An error of the callback, or
// Options.ConnectTimeout, rejects the client as without the call.
func (s *Socket) Disconnect() error {
	if s == nil || s.ses == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.ended:
	case s.acked:
		s.finish(reasonServerDisconnect, s.farewell())
	default:
		s.leaving = max(s.leaving, leaveNamespace)
	}
	return nil
}

// SendPacket implements Endpoint. It accepts an EVENT without an acknowledgement ID and
// sends it to the namespace of the socket, whatever p.Namespace is; any other packet is
// parser.ErrInvalid. A nil error means that the packet is queued, not that the client has
// received it. Before the client has its CONNECT ack, the packet waits behind the ack and
// counts in the outbound queue; it is discarded when the CONNECT gets no ack.
//
// The error matches ErrSocketClosed once the socket has ended and the error of ctx when ctx
// has ended. ErrMessageTooLarge and ErrTooManyAttachments report a packet past the limits of
// Options; the session stays open. ErrWriteBufferFull reports a packet that does not fit in
// the outbound queue: it closes the session with all its sockets and discards the queue. Of
// the calls that meet the full queue one gets that error and the others ErrSocketClosed.
func (s *Socket) SendPacket(ctx context.Context, p parser.Packet) error {
	if !s.Connected() {
		return ErrSocketClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.Type != parser.Event || p.ID != nil {
		return parser.ErrInvalid
	}
	p.Namespace = s.nsp.name
	g, err := s.nsp.srv.encode(p)
	if err != nil {
		return err
	}
	return s.send(g)
}

// send queues g, behind the CONNECT ack while that is pending. An overflow of the queue ends
// the session.
func (s *Socket) send(g group) error {
	s.mu.Lock()
	err := ErrSocketClosed
	switch {
	case s.ended:
	case s.acked:
		err = s.ses.out.push(g)
	default:
		if err = s.ses.out.reserve(g.size); err == nil {
			s.held = append(s.held, g)
			s.kept++
			s.keptBytes += g.size
		}
	}
	s.mu.Unlock()
	if errors.Is(err, ErrWriteBufferFull) {
		s.ses.fail(reasonWriteBufferFull, s.nsp.name, err)
	}
	return err
}

// RequestAck implements Endpoint. The skeleton always returns ErrNotImplemented.
func (*Socket) RequestAck(context.Context, parser.Packet) (parser.Arguments, error) {
	return parser.Arguments{}, ErrNotImplemented
}

// Join adds the socket to rooms. The skeleton always returns ErrNotImplemented.
func (*Socket) Join(...Room) error { return ErrNotImplemented }

// Leave removes the socket from rooms. The skeleton always returns ErrNotImplemented.
func (*Socket) Leave(...Room) error { return ErrNotImplemented }
