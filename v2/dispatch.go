package socketio

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/sshaplygin/go-socket.io/v2/parser"
)

var errHandlerQueueFull = errors.New("socketio: handler queue full")

// inbound is an EVENT that waits for the worker of its socket.
type inbound struct {
	packet parser.Packet
	size   int // of the payload and the attachments, towards Options.HandlerQueueBytes
}

// receive takes an EVENT or ACK for the socket. It runs on the reader and waits for nothing:
// a full handler queue closes the session. One that arrives while the CONNECT is pending, or
// after the socket has ended, is dropped.
func (s *Socket) receive(p parser.Packet) {
	if p.Type == parser.Ack {
		s.resolve(p)
		return
	}
	e := inbound{packet: p, size: len(p.Data)}
	for _, b := range p.Attachments {
		e.size += len(b)
	}
	o := &s.nsp.srv.opts
	s.mu.Lock()
	connected := s.acked && !s.ended
	full := len(s.queue) >= o.HandlerQueueEvents || e.size > o.HandlerQueueBytes-s.queued
	if connected && !full {
		s.queue = append(s.queue, e)
		s.queued += e.size
		s.wake()
	}
	s.mu.Unlock()
	switch {
	case !connected:
		s.ses.dropped(p)
	case full:
		s.ses.fail(reasonHandlerQueueFull, s.nsp.name, errHandlerQueueFull)
	}
}

// wake starts the worker unless it runs. mu is held.
func (s *Socket) wake() {
	if s.working {
		return
	}
	s.working = true
	s.nsp.srv.userCode.enter()
	go s.work(nil)
}

// task is what the worker does next.
type task int

const (
	rest          task = iota // the worker has ended
	runEvent                  // call the handler of the event
	runDisconnect             // call OnDisconnect
)

// next decides what the worker does. An event that it returns has started: Disconnect can
// return before the first line of the handler runs, but no event starts after that.
func (s *Socket) next() (task, parser.Packet) {
	s.mu.Lock()
	switch {
	case !s.ended && len(s.queue) > 0:
		e := s.queue[0]
		s.queue[0] = inbound{} // the array lives on
		s.queue = s.queue[1:]
		s.queued -= e.size
		s.mu.Unlock()
		return runEvent, e.packet
	case s.ended && s.calls.onDisconnect != nil && !s.parted:
		s.parted = true
		s.mu.Unlock()
		return runDisconnect, parser.Packet{}
	}
	s.working = false
	s.queue = nil
	ended := s.ended
	s.mu.Unlock()
	if ended {
		s.ses.workerReturned()
	}
	s.nsp.srv.userCode.leave()
	return rest, parser.Packet{}
}

// work is the worker of a socket whose CONNECT ack was queued: the one goroutine that runs
// code of the application for it. It handles the events one after another in the order of
// arrival, then, when the socket has ended, runs OnDisconnect, after which nothing of the
// application runs for the socket. It ends when nothing is left to do, so an idle socket has
// no goroutine and no queue.
//
// Code of the application can end the goroutine with runtime.Goexit wherever it runs: in a
// handler, in OnDisconnect, and in OnError, the Error method or the log handler that conclude
// calls. Another goroutine then goes on, first with what is left to do for current, the event
// that was handled.
func (s *Socket) work(current *call) {
	rested := false
	defer func() {
		if rested {
			return
		}
		// A panic of the application ends the process. Nothing else is done first.
		if cause := recover(); cause != nil {
			panic(cause)
		}
		go s.work(current) // after runtime.Goexit
	}()
	if current != nil {
		s.conclude(current)
		current = nil
	}
	for {
		todo, p := s.next()
		switch todo {
		case runEvent:
			c, args := s.newCall(p)
			current = c
			c.outcome = s.dispatch(c, args)
			s.conclude(c)
			current = nil
		case runDisconnect:
			s.calls.onDisconnect(context.WithoutCancel(s.ctx), s, s.reason)
		default:
			rested = true
			return
		}
	}
}

// call is an event whose handler runs or has run. It does not hold the arguments: they can take
// many times the bytes of the packet, and a typed handler needs them no longer once they are
// decoded.
type call struct {
	name    string
	ack     *responder // nil when the client asked for no acknowledgement
	outcome outcome    // that of runtime.Goexit until the handler has returned
	step    step       // of conclude: the last one that has started
}

// step is one of the steps that follow a handler.
type step int

const (
	running step = iota
	answering
	reporting // to OnError
	logging
)

func (s *Socket) newCall(p parser.Packet) (*call, parser.Arguments) {
	name, args, _ := parser.EventArguments(p) // no error: the assembler has accepted p
	c := &call{name: name, outcome: outcome{failure: handlerFailed, err: errCallbackExited}}
	if p.ID != nil {
		c.ack = &responder{s: s, id: *p.ID}
	}
	return c, args
}

// handler runs a typed handler. acked tells whether the client wants the result: when it does
// not, the result is not encoded.
type handler func(ctx context.Context, s *Socket, args parser.Arguments, acked bool) outcome

// outcome is what an event gave.
type outcome struct {
	reply   *parser.Arguments // for a client that asked: the results, or the AckError of a failure; nil for none
	failure failure
	err     error // of the failure
}

// failure tells why an event failed.
type failure int

const (
	succeeded     failure = iota
	handlerFailed         // the handler returned an error or ended its goroutine
	invalidPayload
	unknownEvent
	invalidResult // the result of the handler has no encoding, or one over a limit
)

// reply returns the acknowledgement of the failure.
func (f failure) reply() parser.Arguments {
	switch f {
	case invalidPayload:
		return failureReply(codeInvalidPayload, "invalid payload")
	case unknownEvent:
		return failureReply(codeUnknownEvent, "unknown event")
	}
	return failureReply(codeInternal, "internal error")
}

// dispatch calls the handler of c: the one of the descriptor, else OnRaw. Both are looked up
// here, when the event starts, because they can be registered on a live namespace.
func (s *Socket) dispatch(c *call, args parser.Arguments) outcome {
	h, raw := s.nsp.handler(c.name)
	switch {
	case h != nil:
		return h(s.ctx, s, args, c.ack != nil)
	case raw != nil:
		e := RawEvent{Name: c.name, Args: args}
		if c.ack != nil {
			e.Ack = c.ack
		}
		if err := raw(s.ctx, s, e); err != nil {
			return failed(err)
		}
		return outcome{}
	}
	return outcome{failure: unknownEvent, err: fmt.Errorf("socketio: no handler for the event %q", clip(c.name, loggedName))}
}

// conclude does what follows the handler of c: it answers, and gives a failure to OnError and
// to the log. A step has started before code of the application runs in it, so when that ends
// the goroutine, the next call of conclude goes on behind it: no step is repeated or left out.
func (s *Socket) conclude(c *call) {
	for c.step < logging {
		c.step++
		switch c.step {
		case answering:
			s.answer(c)
		case reporting:
			if c.outcome.failure != succeeded && s.calls.onError != nil {
				s.calls.onError(s.ctx, s, c.outcome.err)
			}
		case logging:
			s.logFailure(c)
		}
	}
}

// answer answers c, when the client asked and OnRaw has not answered. Only the end of the
// socket hinders it.
func (s *Socket) answer(c *call) {
	reply := c.outcome.reply
	c.outcome.reply = nil // it can be large, and OnError can take its time
	if c.ack == nil {
		return
	}
	if reply != nil {
		g, err := c.ack.encode(*reply)
		if err == nil {
			_ = c.ack.send(g)
			return
		}
		if c.outcome.failure == succeeded {
			c.outcome = unencoded(c.name, err)
		} // else the AckError is over a limit
	}
	if c.outcome.failure == succeeded {
		return
	}
	if g, err := c.ack.encode(c.outcome.failure.reply()); err == nil {
		_ = c.ack.send(g)
	}
}

// logFailure logs the failure of c, at DEBUG when OnError has got it.
func (s *Socket) logFailure(c *call) {
	o := c.outcome
	if o.failure == succeeded {
		return
	}
	level := slog.LevelWarn
	if s.calls.onError != nil {
		level = slog.LevelDebug
	}
	var text any = o.err
	var private *payloadError // also in the error of a handler that returns that of its EmitWithAck
	if errors.As(o.err, &private) {
		text = private.logged()
	}
	args := []any{"sid", s.ses.conn.ID(), "nsp", clip(s.nsp.name, loggedName)}
	message := "socketio: unhandled error"
	if o.failure == handlerFailed {
		message = "socketio: handler error"
		args = append(args, "event", clip(c.name, loggedName))
	}
	s.nsp.srv.log.Log(context.Background(), level, message, append(args, "err", text)...)
}

var errAnswered = errors.New("socketio: the event has been acknowledged")

// responder answers one event at most once.
type responder struct {
	s        *Socket
	id       uint64
	answered atomic.Bool
}

// Respond implements RawAck. An answer that cannot be encoded leaves the event unanswered.
func (r *responder) Respond(ctx context.Context, args parser.Arguments) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	g, err := r.encode(args)
	if err != nil {
		return err
	}
	return r.send(g)
}

func (r *responder) encode(args parser.Arguments) (group, error) {
	p, err := parser.AckPacket(r.s.nsp.name, r.id, args)
	if err != nil {
		return group{}, err
	}
	return r.s.nsp.srv.encode(p)
}

func (r *responder) send(g group) error {
	if !r.answered.CompareAndSwap(false, true) {
		return errAnswered
	}
	return r.s.send(g)
}

// resolve completes the request that p answers. A late, repeated or unknown ID completes
// nothing: an ID is used once in a namespace. It runs on the reader.
func (s *Socket) resolve(p parser.Packet) {
	if p.ID == nil || !s.settleAck(*p.ID, &p) {
		s.ses.dropped(p)
	}
}

// settleAck ends the request id, with answer when there is one, and reports whether it had
// not ended. Who removes the entry decides how the request ends, so an answer is handed over
// in that step. While the CONNECT is pending the client knows no request, so it answers none.
func (s *Socket) settleAck(id uint64, answer *parser.Packet) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	reply := s.acks[id]
	if reply == nil || answer != nil && !s.acked {
		return false
	}
	delete(s.acks, id)
	if answer != nil {
		reply <- *answer // it has room for the only answer
	}
	return true
}

// userCode counts the goroutines that run code of the application: the CONNECT tasks and the
// workers. Its lock is innermost.
type userCode struct {
	mu   sync.Mutex
	n    int
	none chan struct{} // closed when n is 0 again; nil while nobody waits for that
}

func (u *userCode) enter() {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.n++
}

func (u *userCode) leave() {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.n--; u.n == 0 && u.none != nil {
		close(u.none)
		u.none = nil
	}
}

// returned returns a channel that is closed once no such goroutine runs.
func (u *userCode) returned() <-chan struct{} {
	u.mu.Lock()
	defer u.mu.Unlock()
	none := u.none
	if none == nil {
		none = make(chan struct{})
		if u.n == 0 {
			close(none)
		} else {
			u.none = none
		}
	}
	return none
}
