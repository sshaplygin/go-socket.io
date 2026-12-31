package socketio

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/parser"
)

var errHandlerQueueFull = errors.New("socketio: handler queue full")

// inbound is an EVENT that waits for the worker of its socket.
type inbound struct {
	packet  parser.Packet
	size    int // of the payload and the attachments, towards Options.HandlerQueueBytes
	arrived time.Time
	name    string // of a discarded event, whose packet has only the ID left
}

// discard keeps of e what its hooks get: many ended sockets, whose handlers run on, can wait for
// their worker. The name is a copy, because a part of a string holds the whole one in memory.
func (e *inbound) discard() {
	*e = inbound{packet: parser.Packet{ID: e.packet.ID}, arrived: e.arrived, name: strings.Clone(clip(eventName(e.packet.Data), loggedName))}
}

// receive takes an EVENT or ACK for the socket. It runs on the reader and waits for nothing:
// a full handler queue closes the session. One that arrives while the CONNECT is pending, or
// after the socket has ended, is dropped.
func (s *Socket) receive(p parser.Packet) {
	if p.Type == parser.Ack {
		s.resolve(p)
		return
	}
	e := inbound{packet: p, size: len(p.Data), arrived: time.Now()}
	for _, b := range p.Attachments {
		e.size += len(b)
	}
	o := &s.nsp.srv.opts
	s.mu.Lock()
	connected := s.acked && !s.ended
	full := len(s.queue) >= o.HandlerQueueEvents || e.size > o.HandlerQueueBytes-s.queued
	if connected {
		s.received(p)
	}
	if connected && !full {
		s.queue = append(s.queue, e)
		s.queued += e.size
		s.wake(true)
	}
	s.mu.Unlock()
	switch {
	case !connected:
		s.ses.dropped(p)
	case full:
		s.ses.fail(reasonHandlerQueueFull, s.nsp.name, errHandlerQueueFull)
	}
}

// wake starts the worker unless it runs or ConnectEnd has not returned, after which
// startWorker makes up for it. app tells whether the worker runs code of the application, other
// than its log handler. mu is held.
func (s *Socket) wake(app bool) {
	if s.working || !s.reported {
		return
	}
	s.working, s.logsOnly = true, !app
	s.workers().enter()
	go s.work(nil)
}

// workers returns the count that the worker of s is in.
func (s *Socket) workers() *userCode {
	if s.logsOnly {
		return &s.nsp.srv.logging
	}
	return &s.nsp.srv.userCode
}

// startWorker lets the worker run, now that ConnectEnd has returned: no event and no Disconnect
// is reported before it. What has arrived meanwhile starts the worker here, also the end of the
// socket.
func (s *Socket) startWorker() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reported = true
	switch {
	case !s.acked:
	case s.ended:
		s.wake(s.watched())
	case len(s.queue) > 0:
		s.wake(true)
	}
}

// started notes that the goroutine of the worker runs. When s has ended before, it counts s in
// session.outlived, which release then has not done, and reports whether that is one too many.
func (s *Socket) started() (crowded bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.running {
		return false // after runtime.Goexit
	}
	s.running = true
	return s.ended && s.ses.outlives(s)
}

// watched reports whether the application is told of the end of s.
func (s *Socket) watched() bool { return s.calls.onDisconnect != nil || s.nsp.srv.opts.Hooks != nil }

// task is what the worker does next.
type task int

const (
	rest          task = iota // the worker has ended
	runEvent                  // call the handler of the event
	skipEvent                 // report the event, which the end of the socket has discarded
	reportEnd                 // call the Disconnect hook
	runDisconnect             // call OnDisconnect
)

// next decides what the worker does. An event that it returns has started: Disconnect can
// return before the first line of the handler runs, but no event starts after that.
func (s *Socket) next() (task, inbound) {
	s.mu.Lock()
	if len(s.queue) > 0 {
		e := s.queue[0]
		s.queue[0] = inbound{} // the array lives on
		s.queue = s.queue[1:]
		s.queued -= e.size
		todo := runEvent
		if s.ended {
			todo = skipEvent
		}
		s.mu.Unlock()
		return todo, e
	}
	if s.ended {
		todo := rest
		switch {
		case s.parted < reportEnd:
			todo = reportEnd
		case s.parted < runDisconnect && s.calls.onDisconnect != nil:
			todo = runDisconnect
		}
		if todo != rest {
			s.parted = todo
			s.mu.Unlock()
			return todo, inbound{}
		}
	}
	s.working, s.running = false, false
	s.queue = nil
	outlived, workers, over := s.outlived, s.workers(), s.ended
	s.mu.Unlock()
	if over { // no worker starts again, and nothing of the application is left (connectTask.free)
		s.nsp.srv.leave(s.nsp.child)
	}
	if outlived {
		s.ses.workerReturned()
	}
	workers.leave()
	return rest, inbound{}
}

// work is the worker of a socket whose CONNECT ack was queued: the one goroutine that runs
// code of the application for it. It handles the events one after another in the order of
// arrival. When the socket has ended, it reports the discarded events and the end to the hooks
// and runs OnDisconnect, after which nothing of the application runs for the socket. It ends
// when nothing is left to do, so an idle socket has no goroutine and no queue.
//
// Code of the application can end the goroutine with runtime.Goexit wherever it runs: in a
// handler, in OnDisconnect, in a hook, and in OnError, the Error method or the log handler that
// conclude calls. Another goroutine then goes on, first with what is left to do for current,
// the event that was handled.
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
	if s.started() {
		s.ses.fail(reasonHandlerQueueFull, s.nsp.name, errEndedSockets)
	}
	if current != nil {
		s.conclude(current)
		current = nil
	}
	for {
		todo, e := s.next()
		switch todo {
		case runEvent:
			c, args := s.newCall(e)
			current = c
			s.report(c)
			c.outcome = s.dispatch(c, args)
			s.conclude(c)
			current = nil
		case skipEvent:
			current = s.discarded(e)
			s.report(current)
			s.conclude(current)
			current = nil
		case reportEnd:
			s.nsp.srv.hooks.Disconnect(context.WithoutCancel(s.ctx), s.info(), s.reason, s.lived)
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
	info    EventInfo
	arrived time.Time
	hook    context.Context // that EventStart returned
	ctx     context.Context // of the application code: that of the socket with the values of hook
	handler handler         // of the descriptor, nil without one
	raw     RawHandler
	ack     *responder // nil when the client asked for no acknowledgement
	outcome outcome    // that of runtime.Goexit until the handler has returned
	step    step       // of conclude: the last one that has started
}

// step is one of the steps that follow a handler.
type step int

const (
	running step = iota
	answering
	observing // the EventEnd hook
	reporting // to OnError
	logging
)

// newCall looks the handler of e up, when the event starts, because it can be registered on a
// live namespace.
func (s *Socket) newCall(e inbound) (*call, parser.Arguments) {
	name, args, _ := parser.EventArguments(e.packet) // no error: the assembler has accepted it
	c := &call{
		info: EventInfo{Socket: s.info(), Event: name}, arrived: e.arrived, hook: s.ctx, ctx: s.ctx,
		outcome: outcome{failure: handlerFailed, err: errCallbackExited},
	}
	c.handler, c.raw = s.nsp.handler(name)
	c.info.HandlerFound = c.handler != nil
	if id := e.packet.ID; id != nil {
		c.info.AckID, c.info.NeedAck = *id, true
		c.ack = &responder{s: s, id: *id}
	}
	return c, args
}

// discarded returns the call for the hooks of e, which the end of the socket has discarded. Only
// the EventEnd hook is left of its steps.
func (s *Socket) discarded(e inbound) *call {
	h, _ := s.nsp.handler(e.name)
	c := &call{
		info: EventInfo{Socket: s.info(), Event: e.name, HandlerFound: h != nil}, arrived: e.arrived, hook: s.ctx, ctx: s.ctx,
		outcome: outcome{failure: neverStarted, err: ErrSocketClosed}, step: answering,
	}
	if id := e.packet.ID; id != nil {
		c.info.AckID, c.info.NeedAck = *id, true
	}
	return c
}

// report calls the EventStart hook for c.
func (s *Socket) report(c *call) {
	c.hook = s.nsp.srv.hooks.EventStart(s.ctx, c.info)
	c.ctx = withValues(s.ctx, c.hook)
}

// withValues returns a context with the values of observed, which a Start hook returned for life,
// and the end of life. It is life when the hook returned that.
func withValues(life, observed context.Context) context.Context {
	if observed == life {
		return life
	}
	return observedContext{life, observed}
}

type observedContext struct {
	context.Context
	values context.Context
}

func (c observedContext) Value(key any) any { return c.values.Value(key) }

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
	neverStarted  // the socket had ended
)

// concerns reports whether the failure is one for OnError and the log. That the socket had ended
// is none.
func (f failure) concerns() bool { return f != succeeded && f != neverStarted }

// result returns the EventResult.Result of the failure.
func (f failure) result() string {
	switch f {
	case succeeded:
		return EventResultOK
	case invalidPayload:
		return EventResultDecodeError
	case unknownEvent:
		return EventResultNoHandler
	case neverStarted:
		return EventResultClosed
	}
	return EventResultError
}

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

// dispatch calls the handler of c: the one of the descriptor, else OnRaw.
func (s *Socket) dispatch(c *call, args parser.Arguments) outcome {
	switch {
	case c.handler != nil:
		return c.handler(c.ctx, s, args, c.ack != nil)
	case c.raw != nil:
		e := RawEvent{Name: c.info.Event, Args: args}
		if c.ack != nil {
			e.Ack = c.ack
		}
		if err := c.raw(c.ctx, s, e); err != nil {
			return failed(err)
		}
		return outcome{}
	}
	return outcome{failure: unknownEvent, err: fmt.Errorf("socketio: no handler for the event %q", clip(c.info.Event, loggedName))}
}

// conclude does what follows the handler of c: it answers, calls the EventEnd hook, and gives a
// failure to OnError and to the log. A step has started before code of the application runs in
// it, so when that ends the goroutine, the next call of conclude goes on behind it: no step is
// repeated or left out.
func (s *Socket) conclude(c *call) {
	for c.step < logging {
		c.step++
		switch c.step {
		case answering:
			s.answer(c)
		case observing:
			s.nsp.srv.hooks.EventEnd(c.hook, c.info, EventResult{
				Result: c.outcome.failure.result(), Err: c.outcome.err,
				AckQueued: c.ack != nil && c.ack.queued.Load(), Duration: time.Since(c.arrived),
			})
		case reporting:
			if c.outcome.failure.concerns() && s.calls.onError != nil {
				s.calls.onError(c.ctx, s, c.outcome.err)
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
			c.outcome = unencoded(c.info.Event, err)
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
	if !o.failure.concerns() {
		return
	}
	level := slog.LevelWarn
	if s.calls.onError != nil {
		level = slog.LevelDebug
	}
	text := loggedError(o.err)
	args := []any{"sid", s.ses.conn.ID(), "nsp", clip(s.nsp.name, loggedName)}
	message := "socketio: unhandled error"
	if o.failure == handlerFailed {
		message = "socketio: handler error"
		args = append(args, "event", clip(c.info.Event, loggedName))
	}
	s.nsp.srv.log.Log(c.ctx, level, message, append(args, "err", text)...)
}

var errAnswered = errors.New("socketio: the event has been acknowledged")

// responder answers one event at most once.
type responder struct {
	s        *Socket
	id       uint64
	answered atomic.Bool
	queued   atomic.Bool // the answer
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
	err := r.s.submit(g, 0, nil)
	r.queued.Store(err == nil)
	return err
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

// userCode counts the goroutines that run code of the application: the CONNECT tasks, the
// reports of refused CONNECTs and the workers. Its lock is innermost.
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
