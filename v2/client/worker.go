package client

import (
	"context"
	"errors"
	"log/slog"
	"slices"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/internal/sio"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// phase is how far the callbacks of a connection are.
type phase int

const (
	unstarted phase = iota
	opening         // OnConnect runs
	opened          // it has returned nil: the events follow, and OnDisconnect after the end
	over            // no callback is left to start
)

// enlist gives conn, which the server has just answered, to the worker. An ended connection whose
// callbacks have not started goes without them when conn is acknowledged, and a rejection also when
// conn is another one: callbacks that block pile up nothing, however often the client connects
// meanwhile. mu is held.
func (s *Socket) enlist(conn *connection) {
	s.lives = slices.DeleteFunc(s.lives, func(old *connection) bool {
		if old.phase != unstarted || conn.refusal != nil && old.refusal == nil {
			return false
		}
		s.retire(old)
		return true
	})
	s.lives = append(s.lives, conn)
	s.wake()
}

// retire takes conn from the worker: no callback of it starts any more, the events of it that wait
// are forgotten, and arrived drops those that still come, which a connection on a silent session can
// get until its end. Nothing else sets the phase over, so a connection that has left Socket.lives
// has no events. mu is held.
func (s *Socket) retire(conn *connection) {
	conn.phase = over
	s.discard(conn)
}

// wake starts the worker unless it runs or nothing is left to do. mu is held.
func (s *Socket) wake() {
	if !s.working && len(s.lives) > 0 {
		s.working = true
		go s.work(nil)
	}
}

// work is the worker: the one goroutine that runs callbacks and handlers of the socket. It ends
// when nothing is left to do, so a client that waits has only a reader and a writer.
//
// Code of the application can end the goroutine with runtime.Goexit wherever it runs. Another
// goroutine then goes on, first with what is left to do for current.
func (s *Socket) work(current *job) {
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
	for {
		if current == nil {
			if current = s.next(); current == nil {
				rested = true
				return
			}
			s.run(current)
		}
		s.conclude(current)
		current = nil
	}
}

// job is a callback or the handler of an event, and what follows it.
type job struct {
	kind  kind
	conn  *connection
	calls callbacks      // when the job was due
	event *parser.Packet // until the handler runs
	name  string         // of the event
	ack   *responder     // nil when the server asked for no answer
	err   error          // of the callback; that of runtime.Goexit until it has returned
	step  step           // of conclude: the next one
	fail  *sio.Failure   // what is left to report, nil for nothing
	told  bool           // the application gets fail
}

type kind int

const (
	connecting kind = iota
	handling
	disconnecting
	refusing // connection.refusal, which has no callback but OnError
)

// step is one of the steps that follow a callback.
type step int

const (
	settling  step = iota // answer the event, or end the socket after an error of OnConnect
	reporting             // to OnError
	logging
	concluded
)

// next returns what the worker does next, or nil when it ends. What it returns has started: Close
// can return before the first line of the handler runs, but nothing starts after that.
func (s *Socket) next() *job {
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	for len(s.lives) > 0 {
		conn := s.lives[0]
		j := &job{conn: conn, calls: s.calls}
		switch {
		case conn.phase == over:
			s.lives = slices.Delete(s.lives, 0, 1)
		case conn.refusal != nil:
			s.retire(conn)
			j.kind = refusing
			return j
		case conn.phase == unstarted && s.calls.onConnect == nil:
			conn.phase = opened
		case conn.phase == unstarted:
			conn.phase = opening
			j.kind, j.err = connecting, errCallbackExited
			return j
		case len(conn.events) > 0:
			e := conn.events[0]
			conn.events[0] = inbound{} // the array lives on
			conn.events = conn.events[1:]
			s.events--
			s.bytes -= e.size
			j.kind, j.event, j.err = handling, &e.packet, errCallbackExited
			return j
		case conn.ended:
			s.retire(conn)
			if s.calls.onDisconnect != nil {
				j.kind = disconnecting
				return j
			}
		default:
			conn.events = nil
			s.working = false
			return nil
		}
	}
	s.lives = nil
	s.working = false
	return nil
}

// run calls the callback of j.
func (s *Socket) run(j *job) {
	switch j.kind {
	case connecting:
		j.err = j.calls.onConnect(j.conn.ctx, s)
	case handling:
		j.err = s.handle(j)
	case disconnecting:
		j.calls.onDisconnect(context.WithoutCancel(j.conn.ctx), s, j.conn.reason)
	}
}

// handle calls the handler of the event of j.
func (s *Socket) handle(j *job) error {
	p := j.event
	j.event = nil                              // the handler holds what it needs
	name, args, _ := parser.EventArguments(*p) // no error: the assembler has accepted it
	j.name = name
	raw := socketio.RawEvent{Name: name, Args: args}
	if p.ID != nil {
		j.ack = &responder{s: s, conn: j.conn, id: *p.ID}
		raw.Ack = j.ack
	}
	s.c.mu.Lock()
	h := s.handlers[name]
	s.c.mu.Unlock()
	if h == nil {
		return sio.UnknownEvent(name)
	}
	return h(j.conn.ctx, s, raw)
}

// conclude does what follows the callback of j. When code of the application ends the goroutine in
// one of the steps, the next call of conclude goes on behind that step. Only settling starts again,
// with the error for that.
func (s *Socket) conclude(j *job) {
	if j.step == settling {
		err := j.err
		j.err = errCallbackExited
		j.fail = s.settled(j, err)
		j.step = reporting
	}
	if j.step == reporting {
		j.step = logging
		s.report(j)
	}
	if j.step == logging {
		j.step = concluded
		s.logFailure(j)
	}
}

// settled gives err, the result of the callback of j, its effect, and returns what is left to
// report.
func (s *Socket) settled(j *job, err error) *sio.Failure {
	switch j.kind {
	case connecting:
		if s.settledConnect(j.conn, err) {
			return &sio.Failure{Err: err}
		}
	case handling:
		if j.ack == nil {
			return sio.Conclude(j.conn.ctx, nil, err)
		}
		return sio.Conclude(j.conn.ctx, j.ack.Respond, err)
	case refusing:
		j.told = j.conn.told
		return &sio.Failure{Err: j.conn.refusal}
	}
	return nil
}

// settledConnect takes err, the result of OnConnect: nil opens conn for its events, and an error ends
// the socket as Disconnect does, without OnDisconnect. It reports whether err is left to report.
//
// When conn had ended meanwhile, or its session sends nothing any more, the socket goes on as it was.
// An emit that failed because of that is then no error of the application. On such a session conn
// stays the connection of the socket until the reader has the end, and its events are dropped.
func (s *Socket) settledConnect(conn *connection, err error) (failed bool) {
	s.c.mu.Lock()
	gone := conn.ended || conn.ses.silent
	if err == nil {
		conn.phase = opened
	} else {
		s.retire(conn)
		if !gone {
			s.quit(socketio.ErrSocketClosed, socketio.DisconnectReasonClientDisconnect, true)
		}
	}
	s.c.mu.Unlock()
	if err == nil || !gone {
		return err != nil
	}
	return !errors.Is(err, conn.ctx.Err()) && !errors.Is(err, socketio.ErrSocketClosed)
}

// report gives the failure of j to OnError.
func (s *Socket) report(j *job) {
	if j.fail == nil {
		return
	}
	s.c.mu.Lock()
	onError := s.calls.onError
	s.c.mu.Unlock()
	if onError != nil {
		j.told = true
		onError(j.conn.ctx, s, j.fail.Err)
	}
}

// logFailure logs the failure of j, at DEBUG when the application gets it.
func (s *Socket) logFailure(j *job) {
	if j.fail == nil {
		return
	}
	level := slog.LevelWarn
	if j.told {
		level = slog.LevelDebug
	}
	message := "socketio: unhandled error"
	args := []any{"sid", j.conn.ses.conn.ID(), "nsp", s.name}
	if j.fail.Handler {
		message = "socketio: handler error"
		args = append(args, "event", j.name)
	}
	text := sio.Logged(j.fail.Err)
	if e, ok := j.conn.refusal.(*socketio.ConnectError); ok && j.kind == refusing {
		text = e.Message // the error has the data too
	}
	s.c.log.Log(j.conn.ctx, level, message, append(args, "err", text)...)
}
