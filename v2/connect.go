package socketio

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/parser"
)

const (
	// maxWaiting bounds the CONNECTs of a session that wait for a slot.
	maxWaiting = 64

	// rejectionBytes bounds the message of a CONNECT_ERROR before it is escaped. JSON writes
	// a byte as six at most, so the answer fits in controlBytes.
	rejectionBytes = 1 << 10
)

var (
	errTooManyConnects = errors.New("too many concurrent connects")
	errConnectWait     = errors.New("socketio: CONNECT not started within ConnectTimeout")
	errRefusedConnects = errors.New("socketio: the hooks of too many refused CONNECTs still run")
	errCallbackExited  = errors.New("the callback ended its goroutine")
)

// waitingConnect is a CONNECT that waits in session.waiting. It has no socket yet.
type waitingConnect struct {
	nsp   *Namespace // nil when name was not registered: the task looks for it (search)
	name  string     // only when nsp is nil
	auth  json.RawMessage
	after *Socket     // whose slot it takes over, nil for the next free one
	timer *time.Timer // closes the session once the CONNECT waited for ConnectTimeout
	taken bool        // admit has given it a slot or a place in the queue; only the reader uses it
}

func (w *waitingConnect) target() string {
	if w.nsp == nil {
		return w.name
	}
	return w.nsp.name
}

// size is what w counts towards the credentials of the session. A name that no namespace has is as
// much a choice of the client as they are.
func (w *waitingConnect) size() int { return len(w.auth) + len(w.name) }

// child returns the state of the dynamic namespace that lookup has entered for w, or nil.
func (w *waitingConnect) child() *child {
	if w.nsp == nil {
		return nil
	}
	return w.nsp.child
}

// leaving is an end of the socket that the application has asked for while the CONNECT task
// runs. The end of the task carries it out.
type leaving int

const (
	stay leaving = iota
	leaveNamespace
	leaveSession // the session drains then
)

// connect starts the CONNECT task of p, queues it or refuses it. It runs on the reader and
// waits for no callback and no hook. Without either, the answer is queued when it returns.
//
// A session holds at most one CONNECT for each namespace: a socket in sockets, whose task
// may still run, a search or an entry of waiting (session.lookup). Only the reader adds a CONNECT, and
// one that waits becomes a socket in one step under the lock (session.begin). What the reader
// does with the CONNECT it finds is therefore one step with finding it, or concerns a socket,
// which decides under its own lock whether it still can be ended (Socket.replace).
//
// tasks are the sockets whose callbacks have not returned, and so the slots in use, also
// after the socket has ended. While a CONNECT waits for any slot, every slot is in use.
func (ses *session) connect(p parser.Packet) error {
	n, open := ses.srv.lookup(p.Namespace)
	if !open {
		// Shutdown has begun and may not have reached this session. It drains from here
		// on, or a DISCONNECT that follows the dropped CONNECT would be a violation.
		ses.drain(reasonShutdown)
		return nil
	}
	w := &waitingConnect{nsp: n, auth: p.Data}
	if n == nil {
		if ses.srv.dynamic() == nil {
			ses.refuse(nil, p.Namespace, ErrUnknownNamespace)
			return nil
		}
		w.name = p.Namespace
	}
	defer func() {
		if !w.taken {
			ses.srv.leave(w.child())
		}
	}()
	s, current, err := ses.admit(w)
	if current != nil {
		if w.after, err = current.replace(); err != nil {
			return err
		}
		s, _, err = ses.admit(w) // current has left, and only this goroutine adds another
	}
	switch {
	case errors.Is(err, errTooManyConnects):
		ses.refuse(n, w.target(), err)
	case err != nil:
		ses.overflow(ses.info(n))
	case s == nil: // it waits, or the session has ended
	case s.search == nil && s.calls.middleware == nil && s.calls.onConnect == nil && ses.srv.opts.Hooks == nil:
		s.connect()
	default:
		go s.connect()
	}
	return nil
}

// replace ends the unanswered task of s for a CONNECT that arrived after it. It returns s
// when that CONNECT has to wait for the callbacks of s, nil when s ended by itself meanwhile,
// and errConnected when s has queued its CONNECT ack. Without an error, s has left the
// session.
func (s *Socket) replace() (*Socket, error) {
	s.mu.Lock()
	acked, pending := s.acked, !s.ended && !s.acked
	if pending {
		s.finish(reasonClientDisconnect, nil)
	}
	s.mu.Unlock()
	if acked {
		return nil, errConnected
	}
	if !pending {
		return nil, nil
	}
	s.drainRecorded()
	return s, nil
}

// lookup returns what the session has for the namespace called name: its socket, its search, or
// the place of its CONNECT in waiting, else nil and -1. It is the only way to ask. mu is held,
// and a caller that acts on a search or on a CONNECT that waits does so before it releases mu.
func (ses *session) lookup(name string) (s *Socket, q *search, place int) {
	return ses.sockets[name], ses.searches[name],
		slices.IndexFunc(ses.waiting, func(w *waitingConnect) bool { return w.target() == name })
}

// info identifies a CONNECT to n that has no socket. The name of a namespace that is not registered
// (nil) is left out: the client has chosen it, and metrics have it.
func (ses *session) info(n *Namespace) SocketInfo {
	if n == nil {
		return SocketInfo{SID: ses.conn.ID()}
	}
	i := n.info()
	i.SID = ses.conn.ID()
	return i
}

// admit starts w or puts it into the queue, in the place of a CONNECT that waits for the same
// namespace. A search for the same namespace ends first, without an answer (Socket.replace). When the
// namespace has a socket, it does nothing and returns that as current. Otherwise it returns the
// socket of the started task, whose connect the caller runs, and no socket when w waits or the
// session has ended. The error is errTooManyConnects, or ErrWriteBufferFull when the answer cannot be
// reserved: the caller then ends the session.
func (ses *session) admit(w *waitingConnect) (started, current *Socket, err error) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.state != sessionOpen {
		return nil, nil, nil
	}
	current, q, place := ses.lookup(w.target())
	if current != nil {
		return nil, current, nil
	}
	if q != nil {
		ses.endSearch(q, reasonClientDisconnect, nil)
		w.after = q.s
	}
	if _, running := ses.tasks[w.after]; !running {
		w.after = nil // its callbacks have returned meanwhile
	}
	if place >= 0 {
		w.after = ses.withdraw(place).after
	} else {
		place = len(ses.waiting)
	}
	waits := w.after != nil || len(ses.tasks) >= ses.srv.opts.MaxConcurrentConnects
	if waits && len(ses.waiting) >= maxWaiting || w.size() > ses.srv.opts.HandlerQueueBytes-ses.authBytes {
		return nil, nil, errTooManyConnects
	}
	if !waits {
		started, err = ses.begin(w)
		w.taken = started != nil
		return started, nil, err
	}
	w.taken = true
	ses.authBytes += w.size()
	ses.waiting = slices.Insert(ses.waiting, place, w)
	w.timer = time.AfterFunc(ses.srv.opts.ConnectTimeout, func() { ses.overdue(w) })
	return nil, nil, nil
}

// begin gives a slot to w, which is not in the queue, reserves the answer and creates the
// socket, which has no namespace yet when w has none and then waits in a search. It and settleSearch
// are the only places where a socket enters the session. mu is held. It returns no
// socket when the session has ended.
func (ses *session) begin(w *waitingConnect) (*Socket, error) {
	if ses.state != sessionOpen {
		return nil, nil
	}
	name := w.target()
	if s, q, place := ses.lookup(name); s != nil || q != nil || place >= 0 {
		// One of them would belong to no session and never end.
		panic("socketio: two CONNECTs of one namespace in a session")
	}
	reserved := controlBytes + len(name)
	if err := ses.out.reserve(reserved); err != nil {
		if errors.Is(err, ErrSocketClosed) { // whoever closed the queue ends the session
			err = nil
		}
		return nil, err
	}
	s := newSocket(ses, w.auth)
	if w.nsp == nil {
		s.search = &search{s: s, name: name, reserved: reserved}
		if ses.searches == nil {
			ses.searches = make(map[string]*search)
		}
		ses.searches[name] = s.search
	} else {
		s.attach(w.nsp)
		s.kept, s.keptBytes = 1, reserved
		ses.sockets[name] = s
	}
	ses.authBytes += w.size()
	ses.tasks[s] = struct{}{}
	ses.srv.userCode.enter()
	return s, nil
}

// vacate frees the slot of s, whose callbacks have returned, and starts the CONNECT that
// waits for them, else the first one that waits for any slot.
func (ses *session) vacate(s *Socket) {
	defer ses.srv.userCode.leave()
	ses.mu.Lock()
	delete(ses.tasks, s)
	place := slices.IndexFunc(ses.waiting, func(w *waitingConnect) bool { return w.after == s })
	if place < 0 {
		place = slices.IndexFunc(ses.waiting, func(w *waitingConnect) bool { return w.after == nil })
	}
	if place < 0 {
		ses.mu.Unlock()
		return
	}
	w := ses.dequeue(place)
	next, err := ses.begin(w)
	ses.mu.Unlock()
	if next == nil {
		ses.srv.leave(w.child())
	}
	switch {
	case err != nil:
		ses.overflow(ses.info(w.nsp))
	case next != nil:
		go next.connect()
	}
}

// withdraw is dequeue for a CONNECT that gets no slot.
func (ses *session) withdraw(place int) *waitingConnect {
	w := ses.dequeue(place)
	ses.srv.leave(w.child())
	return w
}

// dequeue takes the CONNECT at place out of the queue. mu is held.
func (ses *session) dequeue(place int) *waitingConnect {
	w := ses.waiting[place]
	ses.waiting = slices.Delete(ses.waiting, place, place+1)
	ses.authBytes -= w.size()
	w.timer.Stop()
	return w
}

// overdue closes the session when w still waits.
func (ses *session) overdue(w *waitingConnect) {
	ses.mu.Lock()
	place := slices.Index(ses.waiting, w)
	if place >= 0 {
		ses.withdraw(place)
	}
	ses.mu.Unlock()
	if place >= 0 {
		name := w.target()
		if w.nsp == nil {
			name = withoutPayload(name)
		}
		ses.fail(reasonHandlerQueueFull, name, errConnectWait)
	}
}

// refuse answers a CONNECT to n, or to the name nsp when that is not registered (nil), that gets no
// task, logs it and reports it to the hooks. Those of the application run on a goroutine of their own,
// not on the reader. For a name that is not registered they get ErrUnknownNamespace, whatever the cause.
func (ses *session) refuse(n *Namespace, nsp string, cause error) {
	srv, info, reported := ses.srv, ses.info(n), cause
	if n == nil {
		info.Namespace = withoutPayload(nsp)
		if cause != ErrUnknownNamespace {
			reported = unmatched(cause)
		}
	}
	ses.mu.Lock()
	if ses.state != sessionOpen {
		ses.mu.Unlock()
		return
	}
	srv.userCode.enter() // before the answer, for a Shutdown that comes behind it
	ses.mu.Unlock()

	answer, _ := rejection(nsp, cause.Error(), nil)
	if err := ses.out.push(answer); err != nil {
		defer srv.userCode.leave()
		if !errors.Is(err, ErrSocketClosed) { // else the session drains or has ended
			ses.overflow(ses.info(n))
		}
		return
	}
	if srv.opts.Hooks != nil {
		go ses.reportRefused(info, reported)
	} else {
		defer ses.reportRefused(info, reported) // also when the log handler ends the goroutine
	}
	srv.log.WarnContext(ses.ctx, "socketio: unhandled error", "sid", info.SID, "nsp", clip(info.Namespace, loggedName), "err", cause)
}

// withoutPayload returns the name of an unknown namespace as the hooks and records have it. The
// parser takes a CONNECT without the comma behind the name, and its payload is then a part of the
// name: what begins with a brace can be credentials.
func withoutPayload(name string) string {
	before, _, found := strings.Cut(name, "{")
	if !found {
		return name
	}
	return before + "{..."
}

// reportRefused calls the hooks of a CONNECT that was refused for cause, and ends the session when
// more than maxWaiting such calls of the application run: a client could start any number of them.
func (ses *session) reportRefused(info SocketInfo, cause error) {
	hooks := ses.srv.hooks
	defer ses.srv.userCode.leave()
	ses.mu.Lock()
	ses.refused++
	crowded := ses.refused > maxWaiting
	ses.mu.Unlock()
	defer func() {
		ses.mu.Lock()
		ses.refused--
		ses.mu.Unlock()
	}()
	// Deferred, because a log handler can end the goroutine in the record of fail.
	defer func() {
		start, ctx := time.Now(), ses.ctx
		defer func() { hooks.ConnectEnd(ctx, info, cause, time.Since(start)) }()
		ctx = hooks.ConnectStart(ctx, info)
	}()
	if crowded {
		ses.fail(reasonHandlerQueueFull, info.Namespace, errRefusedConnects)
	}
}

// rejection returns the CONNECT_ERROR with message and, unless it is empty, data. Without data
// there is no error: a string has an encoding, and any message fits in controlBytes.
func rejection(nsp, message string, data json.RawMessage) (group, error) {
	body, err := json.Marshal(struct {
		Message string          `json:"message"`
		Data    json.RawMessage `json:"data,omitempty"`
	}{clip(strings.ToValidUTF8(message, "\uFFFD"), rejectionBytes), data})
	if err != nil {
		return group{}, err
	}
	return encodeGroup(parser.Packet{Type: parser.ConnectError, Namespace: nsp, Data: body},
		parser.Limits{MaxEventBytes: controlBytes + len(nsp)}) // what begin has reserved
}

// rejection returns the CONNECT_ERROR for cause. omitted tells why it lacks the data of a
// ConnectError. The methods of cause are code of the application, so no lock is held.
func (s *Socket) rejection(cause error) (answer group, omitted error) {
	message := cause.Error()
	answer, _ = rejection(s.nsp.name, message, nil)
	var e *ConnectError
	if !errors.As(cause, &e) || e == nil || len(e.Data) == 0 {
		return answer, nil
	}
	full, err := rejection(s.nsp.name, message, e.Data)
	if err == nil {
		err = full.fits(s.nsp.srv.carry)
	}
	if err != nil {
		return answer, fmt.Errorf("socketio: the data of a ConnectError is left out: %w", err)
	}
	return full, nil
}

// connect runs the CONNECT task: the ConnectStart hook, the middleware, OnConnect, the answer, the
// ConnectEnd hook, OnError and, for a socket that ended while an OnConnect ran that returned nil,
// OnDisconnect. The task ends with the answer or without one (Socket.finish), at the deadline at
// the latest; its slot stays in use until its steps are done.
//
// The worker of the socket starts behind ConnectEnd, so that hook is the first one of the socket.
//
// The task of a CONNECT to a name that is not registered finds its namespace behind ConnectStart
// (seek), within the same deadline. When there is none, it answers, and ConnectEnd is the last hook.
func (s *Socket) connect() {
	t := &connectTask{s: s, q: s.search, hook: s.ctx, ctx: s.ctx, err: errCallbackExited}
	start := func() { t.hook = s.ses.srv.hooks.ConnectStart(s.ctx, t.info()) }
	if t.q == nil {
		t.steps = append([]func(){start, t.limit}, t.socketSteps()...)
	} else {
		t.steps = []func(){start, t.limit, t.seek, t.refuse, t.end, t.logRefused, t.free}
	}
	t.run()
}

// socketSteps returns the steps of a task whose namespace is known, behind the start of the deadline.
func (t *connectTask) socketSteps() []func() {
	s := t.s
	return []func(){
		t.callbacks,
		func() { s.expire(t.ctx) },
		t.phrase, t.answer, t.end, s.startWorker, t.logOmitted, t.report, t.leave, t.free,
	}
}

// connectTask is a CONNECT task.
type connectTask struct {
	s     *Socket
	hook  context.Context // that ConnectStart returned
	ctx   context.Context // of the callbacks: that of the socket with the values of hook and the deadline
	stop  func()          // of the deadline, nil without callbacks
	steps []func()        // that have not started

	called   bool  // OnConnect has started
	err      error // of the callbacks; errCallbackExited until they have returned
	reply    group // the CONNECT_ERROR for err
	omitted  error // why it lacks data
	rejected bool  // reply has ended the task, or refuse has

	q       *search // nil when the namespace was known
	message string  // of the CONNECT_ERROR for err, when q finds no namespace
	matched bool    // a rule has matched
	pattern string  // of that rule

	creation *creation // that the CONNECT has waited for, nil before a match
}

// info identifies the CONNECT for the hooks.
func (t *connectTask) info() SocketInfo {
	if t.q != nil {
		if state, _ := t.s.ses.searchState(t.q); state != found {
			return SocketInfo{SID: t.s.ses.conn.ID(), Namespace: withoutPayload(t.q.name), Pattern: t.pattern}
		}
	}
	return t.s.info()
}

// expire is Socket.expire for a task that can be a search still.
func (t *connectTask) expire(ctx context.Context) {
	err := ctx.Err()
	if !errors.Is(err, context.DeadlineExceeded) {
		return
	}
	if t.q == nil || t.s.ses.rejectSearch(t.q, reasonConnectTimeout, err.Error()) == found {
		t.s.expire(ctx)
	}
}

// run runs the steps. Code of the application can end the goroutine with runtime.Goexit in
// each of them. Another goroutine then goes on with the next one, so the slot is always freed.
func (t *connectTask) run() {
	returned := false
	defer func() {
		if returned {
			return
		}
		// A panic of the application or of its adapter ends the process. Nothing else is
		// done first: the code that panics can hold a lock, s.mu and its own included.
		if cause := recover(); cause != nil {
			panic(cause)
		}
		go t.run()
	}()
	for len(t.steps) > 0 {
		step := t.steps[0]
		t.steps = t.steps[1:]
		step()
	}
	returned = true
}

// limit starts the deadline of the search and the callbacks, if there are any.
func (t *connectTask) limit() {
	s := t.s
	if t.q == nil && s.calls.middleware == nil && s.calls.onConnect == nil {
		return
	}
	ctx, cancel := context.WithTimeout(withValues(s.ctx, t.hook), s.ses.srv.opts.ConnectTimeout)
	stop := context.AfterFunc(ctx, func() { t.expire(ctx) })
	t.ctx, t.stop = ctx, func() { stop(); cancel() }
}

// free ends the deadline and gives the slot back. A dynamic namespace is no longer used by the CONNECT,
// unless its ack was queued: the worker then ends the use, when it has told the application of the end
// of the socket (Socket.next).
func (t *connectTask) free() {
	if t.stop != nil {
		t.stop()
	}
	var used *child
	if t.q != nil {
		used = t.q.child
	} else {
		used = t.s.nsp.child
	}
	if !t.acked() {
		t.s.ses.srv.leave(used)
	}
	t.s.ses.vacate(t.s)
}

func (t *connectTask) acked() bool {
	t.s.mu.Lock()
	defer t.s.mu.Unlock()
	return t.s.acked
}

// end calls the ConnectEnd hook.
func (t *connectTask) end() {
	t.s.ses.srv.hooks.ConnectEnd(t.hook, t.info(), t.result(), time.Since(t.s.created))
}

// result returns why the client got no CONNECT ack, or nil.
func (t *connectTask) result() error {
	if t.q != nil {
		if state, reason := t.s.ses.searchState(t.q); state != found {
			return t.searchResult(reason)
		}
	}
	t.s.mu.Lock()
	acked, reason := t.s.acked, t.s.reason
	t.s.mu.Unlock()
	switch {
	case acked:
		return nil
	case t.rejected:
		return t.err
	case reason == reasonConnectTimeout:
		return context.DeadlineExceeded
	}
	return fmt.Errorf("%w: %s", ErrSocketClosed, reason)
}

// callbacks calls the middleware and OnConnect until one fails. When the task ends meanwhile,
// only the ConnectEnd hook and the last step are left.
func (t *connectTask) callbacks() {
	s := t.s
	for _, m := range s.calls.middleware {
		if err := m(t.ctx, s, s.auth); err != nil {
			t.err = err
			return
		}
		s.expire(t.ctx)
		if !s.advance(false) {
			t.steps = []func(){t.end, t.free}
			return
		}
	}
	if !s.advance(true) {
		t.steps = []func(){t.end, t.free}
		return
	}
	if s.calls.onConnect != nil {
		t.called = true
		t.err = s.calls.onConnect(t.ctx, s)
		return
	}
	t.err = nil
}

// phrase makes the CONNECT_ERROR, first the one for an Error method that does not return.
func (t *connectTask) phrase() {
	if t.err != nil {
		t.reply, _ = rejection(t.s.nsp.name, errCallbackExited.Error(), nil)
		t.reply, t.omitted = t.s.rejection(t.err)
	}
}

func (t *connectTask) answer() {
	if t.err == nil {
		t.s.open()
		return
	}
	if t.rejected = t.s.reject(reasonServerDisconnect, t.reply); t.rejected {
		t.s.drainRecorded()
	}
}

func (t *connectTask) logOmitted() {
	if t.rejected && t.omitted != nil {
		t.s.nsp.srv.log.WarnContext(t.ctx, "socketio: unhandled error",
			"sid", t.s.ses.conn.ID(), "nsp", clip(t.s.nsp.name, loggedName), "err", t.omitted)
	}
}

// report gives the failure of OnConnect to OnError.
func (t *connectTask) report() {
	if t.s.calls.onError == nil || !t.called {
		return
	}
	if err := t.failure(); err != nil {
		t.s.calls.onError(t.ctx, t.s, err)
	}
}

// failure returns the error of OnConnect for OnError. After the deadline that is the error of
// the context when OnConnect has none. When the task has ended without an answer, the error of
// the context only tells the application what OnDisconnect or the client has caused.
func (t *connectTask) failure() error {
	switch {
	case t.rejected:
		return t.err
	case t.s.endedFor() == reasonConnectTimeout:
		if t.err == nil {
			return t.ctx.Err()
		}
		return t.err
	case t.err == nil, errors.Is(t.err, t.ctx.Err()), errors.Is(t.err, context.Cause(t.ctx)):
		return nil
	}
	return t.err
}

// leave calls OnDisconnect for a socket whose OnConnect returned nil and which has ended
// before. The worker does it for an acked one.
func (t *connectTask) leave() {
	s := t.s
	if t.called && t.err == nil && !t.acked() && s.calls.onDisconnect != nil {
		s.calls.onDisconnect(context.WithoutCancel(s.ctx), s, s.reason)
	}
}

// endedFor returns the reason of the end of s, or "".
func (s *Socket) endedFor() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reason
}

// advance reports whether the next callback may start. With join it then puts the socket,
// which every middleware has accepted, into the room of its ID and the rooms that a middleware
// has joined.
func (s *Socket) advance(join bool) bool {
	s.mu.Lock()
	ended, leaves := s.ended, s.leaving != stay
	if join && !ended && !leaves {
		s.joined = true
		s.nsp.enter(s)
		s.changeRooms(append([]Room{s.id}, s.early...), nil)
		s.early = nil
	}
	s.mu.Unlock()
	if ended {
		return false
	}
	if leaves {
		answer, _ := rejection(s.nsp.name, ErrSocketClosed.Error(), nil)
		if s.reject(reasonServerDisconnect, answer) {
			s.drainRecorded()
		}
	}
	return !leaves
}

// expire ends the task when the deadline of ctx has passed, unless it has ended. Both the
// timer of ctx and the return of a callback call it, so a callback that returns because of
// the deadline does not win against it.
func (s *Socket) expire(ctx context.Context) {
	if err := ctx.Err(); errors.Is(err, context.DeadlineExceeded) {
		answer, _ := rejection(s.nsp.name, err.Error(), nil)
		if s.reject(reasonConnectTimeout, answer) {
			s.drainRecorded()
		}
	}
}

// reject ends the task with the CONNECT_ERROR answer, unless it has ended, and reports whether
// it did. The caller then calls drainRecorded.
func (s *Socket) reject(reason string, answer group) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended || s.acked {
		return false
	}
	s.finish(reason, &answer)
	return true
}

// open ends the task with the CONNECT ack, behind which the packets sent so far follow, and
// carries out a recorded end. The ack is not queued when the socket has ended, or ends here
// because its session no longer is open.
func (s *Socket) open() {
	ack := encodeControl(parser.Connect, s.nsp.name, []byte(`{"sid":"`+string(s.id)+`"}`))
	crowded := false
	s.mu.Lock()
	if !s.ended {
		if s.ses.answer(s, append([]group{ack}, s.held...)) {
			s.acked, s.since = true, time.Now()
			s.appear() // before Flush can return
			for i := range s.held {
				s.sent(&s.held[i])
			}
			s.held = nil
			for _, written := range s.flushes {
				s.ses.out.flush(written)
			}
			s.flushes = nil
			if s.leaving != stay {
				crowded = s.finish(reasonServerDisconnect, s.farewell())
			}
		} else {
			s.finish("", nil) // for the reason of the session
		}
	}
	s.mu.Unlock()
	if crowded {
		s.ses.fail(reasonHandlerQueueFull, s.nsp.name, errEndedSockets)
	}
	s.drainRecorded()
}

// answer queues the CONNECT ack of s and the groups behind it in place of what s has
// reserved. It queues nothing and returns false when the session has ended or drains.
func (ses *session) answer(s *Socket, groups []group) bool {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.state != sessionOpen {
		return false
	}
	ses.authBytes -= len(s.auth)
	ses.out.settle(s.kept, s.keptBytes, groups...)
	return true
}

// drainRecorded drains the session when the application has asked for its end during the
// task of s, which has ended. The caller holds no lock.
func (s *Socket) drainRecorded() {
	if s.leaving == leaveSession {
		s.ses.drain(reasonServerDisconnect)
	}
}
