package client

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/internal/sio"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

type socketState int

const (
	fresh     socketState = iota // no Connect yet: what is emitted waits
	expected                     // wanted, and no CONNECT sent: Connect dials, or a reconnection runs
	pending                      // the CONNECT is sent
	connected                    // the server has acknowledged it
	ended                        // until the next Connect
)

// socket is the client in one namespace, across its connections. Client.mu guards what changes.
type socket struct {
	c        *Client
	name     string
	hello    sio.Group // the CONNECT
	farewell sio.Group // the DISCONNECT

	state    socketState
	attempt  *attempt    // while expected or pending, nil when no call of Connect waits
	conn     *connection // while pending or connected
	calls    callbacks
	handlers map[string]socketio.ClientRawHandler

	held     []*emission // emitted without a connection; they have their budget in Client.out
	requests int         // that wait for an answer, held or sent
	nextID   uint64      // of a request; it goes on across connections, so a late answer completes no other request
	ends     int         // connections that have ended

	// The worker (work).
	lives   []*connection // with callbacks or events left, in order; the last one can be conn
	working bool
	events  int // that wait, of all connections
	bytes   int // of these
}

type callbacks struct {
	onConnect    func(context.Context, *Client) error
	onDisconnect func(context.Context, *Client, string)
	onError      func(context.Context, *Client, error)
}

// connection is one life of a socket, from its CONNECT on. Client.mu guards what changes.
type connection struct {
	ses    *session
	id     socketio.SocketID // set before OnConnect runs, "" until the ack
	ctx    context.Context
	cancel context.CancelFunc
	ended  bool
	reason string // of the end
	acks   map[uint64]chan parser.Packet

	refusal *socketio.ConnectError // of the server: OnError is the only callback
	told    bool                   // a call of Connect has got refusal

	phase  phase
	events []inbound // that wait
}

// inbound is an EVENT that waits for the worker.
type inbound struct {
	packet parser.Packet
	size   int // of the payload and the attachments
}

// emission is a message on its way to the queue, one that waits for the CONNECT ack, or a request that
// waits for its answer.
type emission struct {
	group sio.Group
	// Of a request. Who takes it out of socket.held or connection.acks sends the answer on reply or
	// closes it, in the same step.
	id    uint64
	reply chan parser.Packet
}

// greet sends the CONNECT on ses. mu is held.
func (s *socket) greet(ses *session) {
	conn := &connection{ses: ses, acks: make(map[uint64]chan parser.Packet)}
	conn.ctx, conn.cancel = context.WithCancel(context.Background())
	s.conn, s.state = conn, pending
	ses.out.Settle(0, 0, s.hello)
}

// accepted takes the CONNECT ack: what was held goes out behind it. mu is held.
func (s *socket) accepted(id socketio.SocketID) {
	s.conn.id, s.state = id, connected
	s.conn.ses.recovers = true
	size, groups := 0, make([]sio.Group, 0, len(s.held))
	for _, e := range s.held {
		size += e.group.Size()
		groups = append(groups, e.group)
		e.group = nil // the queue has it, and the request can wait long
		if e.reply != nil {
			s.conn.acks[e.id] = e.reply
		}
	}
	s.held = nil
	s.conn.ses.out.Settle(len(groups), size, groups...)
	s.settle(nil)
	s.enlist(s.conn)
}

// refused takes a CONNECT_ERROR, which ends the client. mu is held.
func (s *socket) refused(e *socketio.ConnectError) {
	conn := s.conn
	conn.refusal, conn.told = e, s.attempt != nil
	s.c.shut(e, "", false)
	s.enlist(conn)
}

// end ends the socket unless it has ended or never begun: err is for Connect, and reason for
// OnDisconnect. mu is held.
func (s *socket) end(err error, reason string, own bool) {
	if s.state == fresh || s.state == ended {
		return
	}
	size := 0
	for _, e := range s.held {
		size += e.group.Size()
		if e.reply != nil {
			s.requests--
			close(e.reply)
		}
	}
	s.c.out.Settle(len(s.held), size)
	s.held = nil
	s.sever(reason, own)
	s.state = ended
	s.settle(err)
}

// interrupt ends the connection of a socket that a reconnection connects again: what is held and
// the calls of Connect wait for that. mu is held.
func (s *socket) interrupt(reason string) {
	if s.state == pending || s.state == connected {
		s.sever(reason, false)
		s.state = expected
	}
}

// sever ends the connection, if there is one. The caller changes the state. mu is held.
func (s *socket) sever(reason string, own bool) {
	if own || reason == socketio.DisconnectReasonHandlerQueueFull {
		for _, conn := range s.lives {
			s.discard(conn)
		}
	}
	if conn := s.conn; conn != nil {
		s.ends++
		conn.ended, conn.reason = true, reason
		conn.cancel()
		for _, reply := range conn.acks {
			s.requests--
			close(reply)
		}
		conn.acks = nil
		if s.state == pending {
			s.discard(conn)
		}
		s.conn = nil
	}
	s.wake()
}

// arrived takes an EVENT. Before the CONNECT ack it waits too, and is discarded when there is
// none. mu is held.
func (s *socket) arrived(p parser.Packet) error {
	e := inbound{packet: p, size: len(p.Data)}
	for _, b := range p.Attachments {
		e.size += len(b)
	}
	if s.events >= maxHandlerEvents || e.size > s.c.options.queueBytes-s.bytes {
		return errHandlerQueueFull
	}
	s.events++
	s.bytes += e.size
	s.conn.events = append(s.conn.events, e)
	if s.state == connected {
		s.wake()
	}
	return nil
}

// discard forgets the events of conn that wait. mu is held.
func (s *socket) discard(conn *connection) {
	for _, e := range conn.events {
		s.events--
		s.bytes -= e.size
	}
	conn.events = nil
}

// answered gives an ACK to its request and reports whether there is one. An answer before the
// CONNECT ack has none: no request has been sent. mu is held.
func (s *socket) answered(p parser.Packet) bool {
	if p.ID == nil {
		return false
	}
	reply := s.conn.acks[*p.ID]
	if reply == nil {
		return false
	}
	delete(s.conn.acks, *p.ID)
	s.requests--
	reply <- p // it has room for the only answer
	return true
}

func (s *socket) register(name string, h socketio.ClientRawHandler) error {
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

// send is Client.SendPacket for s.
func (s *socket) send(ctx context.Context, p parser.Packet) error {
	return s.post(ctx, p, &emission{})
}

// post encodes p, with the ID of e when e is a request, and submits it.
//
// ctx can be that of a connection, and the next connection must not get what its own OnConnect
// sends again. So no connection has ended between the look at ctx and the step that queues e.
func (s *socket) post(ctx context.Context, p parser.Packet, e *emission) error {
	ends, err := s.admit(ctx)
	if err != nil {
		return err
	}
	if p.Type != parser.Event || p.ID != nil {
		return parser.ErrInvalid
	}
	p.Namespace = s.name
	if e.reply != nil {
		p.ID = &e.id
	}
	if e.group, err = sio.Encode(p, s.c.options.limits, s.c.options.limits.MaxEventBytes); err != nil {
		return err
	}
	for {
		if err = s.submit(e, ends); !errors.Is(err, errOutdated) {
			return err
		}
		if ends, err = s.admit(ctx); err != nil {
			return err
		}
	}
}

// admit returns the error of an emit with ctx, or the number of connections that had ended before
// ctx was found alive.
func (s *socket) admit(ctx context.Context) (ends int, err error) {
	s.c.mu.Lock()
	state, ends := s.state, s.ends
	s.c.mu.Unlock()
	if state == ended {
		return 0, socketio.ErrSocketClosed
	}
	return ends, ctx.Err()
}

// submit queues e, or holds it until the CONNECT ack, unless more connections than ends have ended.
// An overflow of the queue of a connected socket ends the session. A request that is not queued is
// not registered.
func (s *socket) submit(e *emission, ends int) error {
	s.c.mu.Lock()
	if s.ends != ends {
		s.c.mu.Unlock()
		return errOutdated
	}
	if s.state == connected {
		conn := s.conn
		err := s.push(conn, e.group, e.reply != nil)
		if err == nil && e.reply != nil {
			s.requests++
			conn.acks[e.id] = e.reply
			e.group = nil
		}
		s.c.mu.Unlock()
		s.overflowed(conn, err)
		return err
	}
	defer s.c.mu.Unlock()
	switch {
	case s.state == ended:
		return socketio.ErrSocketClosed
	case e.reply != nil && s.requests >= maxPendingAcks:
		return socketio.ErrTooManyPendingAcks
	}
	if err := s.c.out.Hold(e.group.Size()); err != nil {
		return err
	}
	if e.reply != nil {
		s.requests++
	}
	s.held = append(s.held, e)
	return nil
}

// push queues g on conn, unless it is a request past the bound. A g that does not fit ends the
// session, and the caller calls overflowed once it has released mu, which is held.
func (s *socket) push(conn *connection, g sio.Group, request bool) error {
	switch {
	case conn.ended:
		return socketio.ErrSocketClosed
	case request && s.requests >= maxPendingAcks:
		return socketio.ErrTooManyPendingAcks
	}
	err := conn.ses.out.Push(g)
	if errors.Is(err, socketio.ErrWriteBufferFull) {
		s.c.lose(conn.ses, socketio.DisconnectReasonWriteBufferFull)
	}
	return err
}

// overflowed logs err of push when it has ended the session.
func (s *socket) overflowed(conn *connection, err error) {
	if errors.Is(err, socketio.ErrWriteBufferFull) {
		conn.ses.unhandled(s.name, err)
	}
}

// withdraw takes back the request e, which is held or waits for its answer, and reports false when
// it is neither.
func (s *socket) withdraw(e *emission) bool {
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	if i := slices.Index(s.held, e); i >= 0 {
		s.held = slices.Delete(s.held, i, i+1)
		s.c.out.Settle(1, e.group.Size())
	} else if s.conn != nil && s.conn.acks[e.id] == e.reply {
		delete(s.conn.acks, e.id)
	} else {
		return false
	}
	s.requests--
	return true
}

// requestID returns the ID of a new request.
func (s *socket) requestID() (uint64, error) {
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	if s.nextID > parser.MaxID {
		return 0, socketio.ErrAckIDExhausted
	}
	s.nextID++
	return s.nextID - 1, nil
}

// request is Client.RequestAck for s.
func (s *socket) request(ctx context.Context, p parser.Packet) (parser.Arguments, error) {
	timeout := time.NewTimer(s.c.options.ackTimeout)
	defer timeout.Stop()
	id, err := s.requestID()
	if err != nil {
		return parser.Arguments{}, err
	}
	left := ctx.Done() // before the request counts: a context can be code of the application
	e := &emission{id: id, reply: make(chan parser.Packet, 1)}
	if err = s.post(ctx, p, e); err != nil {
		return parser.Arguments{}, err
	}
	select {
	case answer, ok := <-e.reply:
		return result(answer, ok)
	case <-timeout.C:
		err = socketio.ErrAckTimeout
	case <-left:
	}
	if s.withdraw(e) {
		if err == nil {
			err = ctx.Err()
		}
		return parser.Arguments{}, err
	}
	answer, ok := <-e.reply // who has taken e has answered it
	return result(answer, ok)
}

// result is what reply gave: an answer, or the end of the connection.
func result(answer parser.Packet, ok bool) (parser.Arguments, error) {
	if !ok {
		return parser.Arguments{}, socketio.ErrSocketClosed
	}
	return parser.AckArguments(answer)
}

// responder answers one event at most once, on the connection on which it came.
type responder struct {
	s        *socket
	conn     *connection
	id       uint64
	answered atomic.Bool
}

// Respond implements socketio.RawAck. An answer that cannot be encoded leaves the event unanswered.
func (r *responder) Respond(ctx context.Context, args parser.Arguments) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	p, err := parser.AckPacket(r.s.name, r.id, args)
	if err != nil {
		return err
	}
	g, err := sio.Encode(p, r.s.c.options.limits, r.s.c.options.limits.MaxEventBytes)
	if err != nil {
		return err
	}
	if !r.answered.CompareAndSwap(false, true) {
		return errAnswered
	}
	r.s.c.mu.Lock()
	err = r.s.push(r.conn, g, false)
	r.s.c.mu.Unlock()
	r.s.overflowed(r.conn, err)
	return err
}
