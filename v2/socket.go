package socketio

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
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
	joined    bool   // the middleware has passed: the socket is in the adapter
	early     []Room // joined by a middleware, until then
	acked     bool   // the CONNECT ack was queued
	ended     bool
	reason    string  // of the end
	lastRooms []Room  // at the end, nil for a socket that was not in the adapter (LastRooms)
	leaving   leaving // written only while the CONNECT is pending (exit)
	held      []group // sent while the CONNECT is pending, in order
	kept      int     // groups reserved in the queue of the session: the answer and held
	keptBytes int     // of these groups

	// The worker (work), of an acked socket only. The queue exists while it runs.
	reported bool      // ConnectEnd has returned, so the worker can run
	working  bool      // the worker runs, or its goroutine is about to start
	running  bool      // and its goroutine has started (started)
	logsOnly bool      // and only writes the record of the end: the application has no hooks and no OnDisconnect
	outlived bool      // it is counted in session.outlived
	parted   task      // what the worker has started for the end: rest, reportEnd or runDisconnect
	queue    []inbound // events that have not started, in order; once the socket has ended, the discarded ones
	queued   int       // bytes of these events

	since time.Time     // of the CONNECT ack
	lived time.Duration // from then to the end

	// acks are the requests that wait for an answer, by ID. A request ends in the step that
	// removes it: with the answer, by its caller, or with the socket.
	acks map[uint64]chan parser.Packet

	data   *storedData // of SetData, nil without one
	remote remoteHandshake

	search *search // of a CONNECT whose task has to find the namespace first, else nil; for connect

	flushes []chan struct{} // the calls of Flush while the CONNECT is pending (outbound.flush)

	place int // in Namespace.connected, from 1, or 0; Namespace.mu guards it
}

var _ Endpoint = (*Socket)(nil)

// volatileSocket is the Endpoint that Socket.Volatile returns.
type volatileSocket struct{ s *Socket }

// Volatile returns an Endpoint of the socket for messages that are worth nothing when they are
// late, such as a position that the next one replaces. It drops a message unless the client
// connection is ready for it: none of its messages, those of its other namespaces included, waits
// or is being written. A volatile message therefore never waits behind another one, so it never
// exceeds the outbound queue (ErrWriteBufferFull) of a client that reads slowly. One that does not
// fit in the free part of the queue is dropped too, and so is one that is sent before the client has
// its CONNECT ack, thus in a middleware and in Namespace.OnConnect.
//
// A message that is dropped is no error: Event.Emit and SendPacket return nil. AckEvent.EmitWithAck
// and RequestAck return an error that matches ErrVolatileDropped at once, because no answer can come.
// The other errors are those of the socket. After a Flush that returned nil the connection is ready,
// unless something else was sent meanwhile.
//
// Over polling the connection counts as ready also while the client does not poll. One message then
// waits for the next poll, and those after it are dropped.
func (s *Socket) Volatile() Endpoint { return volatileSocket{s} }

func (v volatileSocket) SendPacket(ctx context.Context, p parser.Packet) error {
	return v.s.emit(ctx, eventName(p.Data), p, true)
}

func (v volatileSocket) RequestAck(ctx context.Context, p parser.Packet) (parser.Arguments, error) {
	return v.s.requestAck(ctx, p, true)
}

// localEndpoint returns the socket of this server behind to, nil for another Endpoint, and whether
// to is its Volatile.
func localEndpoint(to Endpoint) (s *Socket, volatile, ok bool) {
	switch to := to.(type) {
	case *Socket:
		return to, false, true
	case volatileSocket:
		return to.s, true, true
	}
	return nil, false, false
}

// newSocket returns the socket of a CONNECT, which attach completes.
func newSocket(ses *session, auth json.RawMessage) *Socket {
	s := &Socket{ses: ses, auth: auth, created: time.Now()}
	s.ctx, s.cancel = context.WithCancel(ses.ctx)
	return s
}

// attach makes s a socket of n, before anyone else gets it.
func (s *Socket) attach(n *Namespace) { s.id, s.nsp, s.calls = newSocketID(), n, n.callbacks() }

// newSocketID returns 20 random characters of 6 bits, as Node.
func newSocketID() SocketID {
	var b [15]byte
	_, _ = rand.Read(b[:]) // never fails
	return SocketID(base64.RawURLEncoding.EncodeToString(b[:]))
}

// info identifies s for the hooks.
func (s *Socket) info() SocketInfo {
	return SocketInfo{SID: s.ses.conn.ID(), SocketID: string(s.id), Namespace: s.nsp.name, Pattern: s.nsp.Pattern()}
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
func (s *Socket) end(reason string) bool { return s.endWith(reason, nil) }

// leave is end with a DISCONNECT for the client.
func (s *Socket) leave(reason string) bool { return s.endWith(reason, s.farewell()) }

func (s *Socket) endWith(reason string, farewell *group) bool {
	ended, crowded := s.tryEnd(reason, farewell)
	if crowded {
		s.ses.fail(reasonHandlerQueueFull, s.nsp.name, errEndedSockets)
	}
	return ended
}

func (s *Socket) tryEnd(reason string, farewell *group) (ended, crowded bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return false, false
	}
	return true, s.finish(reason, farewell)
}

// finish ends the socket for reason, or for that of its session when the session has begun to
// end, because the first cause wins. It is the only function that ends one: it removes the
// socket from the adapter and reports its end to the observers, cancels its context, discards what waits behind a pending CONNECT
// and the events that have not started, ends the requests for an acknowledgement, frees the
// namespace on the session and queues farewell, if any, behind the packets that the socket
// has sent. An acked socket then reports the discarded events and its end to the hooks and runs
// its OnDisconnect on its worker, after the handler that runs. For a pending one ConnectEnd is
// the only hook, and the CONNECT task calls OnDisconnect (connectTask.leave). mu is held and
// the socket has not ended.
//
// It reports whether the session has to end, because too many ended sockets still run code of
// the application. The caller does that with session.fail once it has released mu. A pending
// socket has no worker, so it is never one of them.
func (s *Socket) finish(reason string, farewell *group) (crowded bool) {
	if first := s.ses.endReason(); first != "" {
		reason = first
	}
	s.ended, s.reason = true, reason
	if s.joined {
		s.withdraw()
	}
	s.held, s.early = nil, nil
	for i := range s.queue {
		s.queue[i].discard()
	}
	s.queued = 0
	s.acks, s.flushes = nil, nil
	s.cancel()
	// session.endSockets takes the absence of s for its end, and Shutdown then waits for the
	// callbacks that are counted, so the worker is counted before the release. Until ConnectEnd
	// has returned, the CONNECT task is counted, and it starts the worker (startWorker).
	if s.acked {
		s.lived = time.Since(s.since)
		s.wake(s.watched())
	}
	return s.ses.release(s, farewell)
}

// farewell returns the DISCONNECT for the client.
func (s *Socket) farewell() *group {
	g := encodeControl(parser.Disconnect, s.nsp.name, nil)
	return &g
}

// Disconnect ends the socket: it queues a DISCONNECT behind the packets already sent and
// leaves the Engine.IO session and its other sockets open. The client does not reconnect to
// the namespace by itself. Before Disconnect returns, the context of the socket is cancelled
// and the socket has left its rooms. No event of the socket starts after Disconnect returned,
// except that the first line of a handler whose start was already decided can still follow;
// the events that wait are discarded without an acknowledgement. It does not wait for the handler
// that runs, which can call it, nor for OnDisconnect. A full outbound queue does not hinder
// it. It is idempotent and returns nil, also for a socket that has ended.
//
// Until the client has its CONNECT ack, a call from any goroutine is recorded and returns
// nil, and the socket goes on until the running middleware or OnConnect returns. After a
// middleware no other callback starts, and the client gets a CONNECT_ERROR with the text of
// ErrSocketClosed. After an OnConnect that returned nil the client gets the CONNECT ack, the
// packets already sent and the DISCONNECT, and OnDisconnect runs. An error of the callback, or
// Options.ConnectTimeout, rejects the client as without the call.
func (s *Socket) Disconnect() error {
	s.exit(leaveNamespace)
	return nil
}

// Close ends every socket of the client connection, in all its namespaces, and then closes the
// connection. Each connected socket queues a DISCONNECT behind the packets already sent, and
// its OnDisconnect gets the reason "server namespace disconnect"; a Node client does not
// connect again by itself. Before Close returns, the contexts of these sockets are cancelled
// and they have left their rooms, as after Disconnect. A CONNECT of the client that waits or
// whose middleware or OnConnect runs gets no answer.
//
// The connection closes once everything queued is written, at the latest after
// Options.Engine.PingTimeout, which discards the rest. Until then what the client sends is
// dropped and every send to it returns ErrSocketClosed. Close waits neither for that nor for
// the running handler, which can call it, nor for OnDisconnect.
//
// It is idempotent and returns nil. On a socket that has ended it does nothing, so it does not
// close a connection on which other namespaces go on.
//
// Until the client has its CONNECT ack, a call from any goroutine is recorded and returns nil,
// as with Disconnect: it takes effect when the CONNECT has ended, also when that is for
// another reason, and the client gets the same packets for this namespace.
func (s *Socket) Close() error {
	s.exit(leaveSession)
	return nil
}

// exit is Disconnect, or Close with leaveSession. While the CONNECT is pending, it records how
// the application leaves; the farther end stays. It reports whether it found a socket that had
// not ended.
func (s *Socket) exit(how leaving) bool {
	if s == nil || s.ses == nil {
		return false
	}
	s.mu.Lock()
	ended, acked := s.ended, s.acked
	if !ended && !acked {
		s.leaving = max(s.leaving, how)
	}
	s.mu.Unlock()
	switch {
	case ended:
		return false
	case !acked:
		return true
	case how == leaveSession:
		s.ses.drain(reasonServerDisconnect)
		return true
	}
	return s.leave(reasonServerDisconnect)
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
	return s.emit(ctx, eventName(p.Data), p, false)
}

// emit is SendPacket, or that of Volatile, for an event of the application called name.
func (s *Socket) emit(ctx context.Context, name string, p parser.Packet, volatile bool) error {
	if s != nil && s.ses != nil {
		s.nsp.srv.hooks.Emit(ctx, EmitInfo{Socket: s.info(), Event: name})
	}
	_, err := s.deliver(ctx, name, p, volatile)
	return err
}

// deliver is emit without the Emit hook, for an adapter. It reports whether p was queued: a
// volatile one that was dropped is not, without an error.
func (s *Socket) deliver(ctx context.Context, name string, p parser.Packet, volatile bool) (queued bool, err error) {
	if !s.Connected() {
		return false, ErrSocketClosed
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	g, err := s.nsp.encodeEvent(p)
	if err != nil {
		return false, err
	}
	g.volatile = volatile
	return s.send(ctx, name, g)
}

// send queues g, the event called name, and calls the MessageQueued hook. Its results are those of
// deliver.
func (s *Socket) send(ctx context.Context, name string, g group) (queued bool, err error) {
	switch err := s.submit(g, 0, nil); err {
	case nil:
		s.nsp.srv.hooks.MessageQueued(ctx, EmitInfo{Socket: s.info(), Event: name})
		return true, nil
	case ErrVolatileDropped:
		return false, nil
	default:
		return false, err
	}
}

// submit queues g, behind the CONNECT ack while that is pending. An overflow of the queue ends
// the session. The error is ErrVolatileDropped for a volatile g that was dropped. With a reply it
// registers the request id in the same step, so the answer finds it, and a request that is not queued
// is not registered.
func (s *Socket) submit(g group, id uint64, reply chan parser.Packet) error {
	s.mu.Lock()
	err := ErrSocketClosed
	switch {
	case s.ended:
	case reply != nil && len(s.acks) >= s.nsp.srv.opts.MaxPendingAcks:
		err = ErrTooManyPendingAcks
	case g.volatile && !s.acked:
		err = ErrVolatileDropped
	case s.acked:
		if err = s.ses.out.push(g); err == nil {
			s.sent(&g)
		}
	default:
		if err = s.ses.out.reserve(g.size); err == nil {
			s.held = append(s.held, g)
			s.kept++
			s.keptBytes += g.size
		}
	}
	if err == nil && reply != nil {
		if s.acks == nil {
			s.acks = make(map[uint64]chan parser.Packet)
		}
		s.acks[id] = reply
	}
	s.mu.Unlock()
	if errors.Is(err, ErrWriteBufferFull) {
		s.ses.overflow(s.info())
	}
	return err
}

// RequestAck implements Endpoint. It sends p as SendPacket does, with an acknowledgement ID of
// its own, and waits for the answer of the client. As there, p is an EVENT without an ID: one
// that has an ID, or a packet of another type, is parser.ErrInvalid.
//
// Besides the errors of SendPacket, the error matches ErrTooManyPendingAcks when
// Options.MaxPendingAcks requests of the socket wait already, and ErrAckIDExhausted when the
// namespace has used every ID; nothing is sent then. The namespace counts the requests of all
// its sockets, and one that is refused with an error of SendPacket or with
// ErrTooManyPendingAcks can use up an ID, so the IDs that a client sees have gaps.
//
// The wait ends with an error that matches ErrAckTimeout after Options.AckTimeout,
// ErrSocketClosed when the socket ends, or the error of ctx when ctx ends first. An answer that arrives later is dropped, also when the client
// has connected again and sends it over the new connection. Only a server that was started
// anew counts from 0 again and can take such an answer for that to a request of its own.
//
// Before the client has its CONNECT ack it cannot answer, so a wait in Namespace.OnConnect
// lasts until its ctx ends, and the client is then rejected: the error matches that of ctx or
// ErrSocketClosed.
func (s *Socket) RequestAck(ctx context.Context, p parser.Packet) (parser.Arguments, error) {
	return s.requestAck(ctx, p, false)
}

// requestAck is RequestAck, or that of Volatile.
func (s *Socket) requestAck(ctx context.Context, p parser.Packet, volatile bool) (args parser.Arguments, err error) {
	err = s.ask(ctx, eventName(p.Data), p, volatile, func(answer parser.Arguments) error {
		args = answer
		return nil
	})
	return args, err
}

// ask is requestAck for the event called name. It gives the answer to decode, whose error
// is that of the request.
func (s *Socket) ask(ctx context.Context, name string, p parser.Packet, volatile bool, decode func(parser.Arguments) error) (err error) {
	if s == nil || s.ses == nil {
		return ErrSocketClosed
	}
	id, noID := s.nsp.ackID()
	e, start := EmitInfo{Socket: s.info(), Event: name, AckID: id}, time.Now()
	hooks := s.nsp.srv.hooks
	observed := hooks.EmitStart(ctx, e)
	// Deferred for an UnmarshalJSON that ends the goroutine: the request is pending no longer.
	err = errCallbackExited
	defer func() { hooks.EmitEnd(observed, e, err, time.Since(start)) }()
	answer, err := s.await(ctx, observed, e, noID, p, volatile)
	if err != nil {
		return err
	}
	err = errCallbackExited
	err = decode(answer)
	return err
}

// await sends p as the request of e and waits for its answer until ctx ends. observed is for the
// hook. noID is the error of the acknowledgement ID.
func (s *Socket) await(ctx, observed context.Context, e EmitInfo, noID error, p parser.Packet, volatile bool) (parser.Arguments, error) {
	if !s.Connected() {
		return parser.Arguments{}, ErrSocketClosed
	}
	if err := ctx.Err(); err != nil {
		return parser.Arguments{}, err
	}
	timeout := time.NewTimer(s.nsp.srv.opts.AckTimeout)
	defer timeout.Stop()
	if noID != nil {
		return parser.Arguments{}, noID
	}
	id := e.AckID
	g, err := s.nsp.encodeRequest(p, id)
	if err != nil {
		return parser.Arguments{}, err
	}
	g.volatile = volatile
	reply := make(chan parser.Packet, 1)
	if err := s.submit(g, id, reply); err != nil {
		return parser.Arguments{}, err
	}
	s.nsp.srv.hooks.MessageQueued(observed, e)
	select {
	case answer := <-reply:
		return parser.AckArguments(answer)
	case <-timeout.C:
		err = ErrAckTimeout
	case <-ctx.Done():
		err = ctx.Err()
	case <-s.ctx.Done():
		err = ErrSocketClosed
	}
	if s.settleAck(id, nil) {
		return parser.Arguments{}, err
	}
	// The request had ended in another way: with the answer or with the socket.
	select {
	case answer := <-reply:
		return parser.AckArguments(answer)
	default:
		return parser.Arguments{}, ErrSocketClosed
	}
}

// Join adds the socket to rooms. In a middleware it takes effect when every middleware has
// accepted the socket, and is forgotten when one rejects it. It returns ErrSocketClosed once
// the socket has ended.
func (s *Socket) Join(rooms ...Room) error { return s.updateRooms(rooms, nil) }

// Leave removes the socket from rooms, also from the room of its ID when that is one of them.
// It returns nil, also for a room that the socket is not in and for a socket that has ended,
// which is in no room.
func (s *Socket) Leave(rooms ...Room) error {
	_ = s.updateRooms(nil, rooms) // only ErrSocketClosed
	return nil
}

// updateRooms is changeRooms under the lock. It returns ErrSocketClosed when s has ended.
func (s *Socket) updateRooms(join, leave []Room) error {
	if s == nil || s.ses == nil {
		return ErrSocketClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return ErrSocketClosed
	}
	s.changeRooms(join, leave)
	return nil
}

// changeRooms is the only function that changes the rooms of a socket that has not ended;
// finish removes the socket from all of them. Before the socket is in the adapter, the rooms
// are recorded. mu is held.
func (s *Socket) changeRooms(join, leave []Room) {
	if !s.joined {
		s.early = append(s.early, join...)
		if len(leave) > 0 {
			s.early = slices.DeleteFunc(s.early, func(r Room) bool { return slices.Contains(leave, r) })
		}
		return
	}
	s.moveRooms(join, leave)
}
