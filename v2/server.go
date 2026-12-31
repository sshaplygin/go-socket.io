// Package socketio is the v2 API of a Socket.IO server for Go: the typed event
// descriptors, the Server, Namespace and Socket model, the Adapter contract, the
// observer hooks and the options.
//
// The runtime is being added by the stages listed in docs/ROADMAP.md (2.1 to 2.4). A
// Server creates namespaces, serves Engine.IO sessions and connects their clients to the
// namespaces. The application authenticates a client in Namespace.Use, accepts it in
// Namespace.OnConnect and learns of its end in Namespace.OnDisconnect. The descriptors Event
// and AckEvent handle the events of the clients, send events and wait for acknowledgements;
// Namespace.OnRaw handles events without a schema and Namespace.OnError the failures.
// Socket.Join puts a socket into a room, and Event.EmitTo sends to the rooms that Namespace.To
// selects. Options.Hooks observes all of that. The v1 server, with the reflection based API, is
// the repository-root module github.com/sshaplygin/go-socket.io.
//
// Package client, github.com/sshaplygin/go-socket.io/v2/client, is the client. HandleClient of a
// descriptor registers a handler on it: its Client and Socket implement ClientRegistration.
//
// To move an application from v1 to this module, see the migration guide,
// https://github.com/sshaplygin/go-socket.io/blob/master/docs/MIGRATION.md.
package socketio

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/internal/eio"
	"github.com/sshaplygin/go-socket.io/v2/logger"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// Server owns the Engine.IO sessions, the namespaces and their adapters. NewServer creates
// one; a nil or zero Server serves nothing and behaves as a server that was shut down:
// Namespace returns ErrNamespaceClosed, Shutdown and Close return nil. The methods are safe
// for concurrent use.
type Server struct {
	opts   Options // normalized, Adapter set
	limits parser.Limits
	carry  int // the largest message that the engine writes, with its type byte
	log    *slog.Logger
	hooks  *Hooks // every field is set
	engine *engineio.Server

	ctx    context.Context // of adapter factories; cancelled when shutdown begins
	cancel context.CancelFunc

	changes changes

	mu         sync.Mutex // no lock but that of a userCode is taken while it is held; settle holds changes.boundary
	closing    bool
	sessions   map[*session]struct{}    // accepted before shutdown began and not closed
	namespaces map[string]*creation     // nil only in the zero Server
	closeErrs  []error                  // of Adapter.Close
	running    int                      // creations in progress; grows only while closing is false
	idle       chan struct{}            // closed once closing is set and running is 0
	departing  map[string]chan struct{} // namespaces whose removal is being reported; closed then

	rules    atomic.Pointer[[]*rule] // of NamespaceFunc, nil without one; replaced as a whole under mu
	removals userCode                // removals of a namespace whose adapter is not closed; grows only while closing is false

	teardown sync.Once
	finished chan struct{} // closed once teardown has closed the adapters
	userCode userCode
	logging  userCode // the workers that only write the record of the end of a socket, and records about a child
}

// creation is a namespace being created or, once ready is closed, its outcome: nsp when
// it is registered, else err. nsp is written under Server.mu, err before ready is closed.
type creation struct {
	ready chan struct{}
	nsp   *Namespace
	err   error

	child *child          // nil for an ordinary namespace
	after <-chan struct{} // closed once the removal of the last namespace of the name is reported; or nil

	// Who logs the failure of a dynamic namespace (Server.unheard). Server.mu guards them.
	waits  int  // CONNECT tasks that wait for the outcome and have not called unheard
	heard  bool // one of them reports the failure
	failed bool // before shutdown began
}

// NewServer validates opts and returns a server. It creates no namespace, "/"
// included: a CONNECT to a namespace the application has not created with
// Server.Namespace is unknown, unless a rule of Server.NamespaceFunc takes its name. The server runs
// a goroutine that accepts sessions; the caller ends it with Shutdown or Close.
func NewServer(opts Options) (*Server, error) {
	o, err := opts.Normalize()
	if err != nil {
		return nil, err
	}
	if o.Adapter == nil {
		o.Adapter = MemoryAdapter
	}
	if o.Logger == nil {
		o.Logger = o.Engine.Logger // nil too means logger.Log, in both layers
	}
	engine := o.Engine // a copy: the caller can use its options for another server
	engine.Logger = o.Logger
	if engine.PayloadPreviewBytes > 0 {
		p := newPreviews(o.PreviewExclude, engine.PayloadRedactor)
		engine.PayloadRedactor = p.redact
		engine.Hooks = engineio.ChainHooks(engine.Hooks, p.hooks())
	}
	s := &Server{
		opts: o,
		limits: parser.Limits{
			MaxEventBytes: o.MaxEventBytes, MaxAttachments: o.MaxAttachments, AttachmentTimeout: o.AttachmentTimeout,
		},
		carry:      largestMessage(&engine),
		log:        logger.Wrap(o.Logger),
		engine:     engineio.NewServer(&engine),
		sessions:   make(map[*session]struct{}),
		namespaces: make(map[string]*creation),
		departing:  make(map[string]chan struct{}),
		idle:       make(chan struct{}),
		finished:   make(chan struct{}),
	}
	s.hooks = ChainHooks(o.Hooks, LoggingHooks(s.log))
	s.ctx, s.cancel = context.WithCancel(context.Background())
	go s.accept()
	return s, nil
}

// largestMessage returns the limit that the websocket transport which the engine uses for e
// applies to a message it writes. A transport of another type applies its own, which is not
// known here.
func largestMessage(e *engineio.Options) int {
	if e.MaxPayload > 0 {
		return e.MaxPayload
	}
	used := transport.Transport(websocket.Default) // of an empty list
	if len(e.Transports) > 0 {
		used = nil
	}
	for _, t := range e.Transports { // of two with one name the engine uses the last
		if t.Name() == websocket.Default.Name() {
			used = t
		}
	}
	if ws, ok := used.(*websocket.Transport); ok && ws.MaxPayload > 0 {
		return ws.MaxPayload
	}
	return payload.DefaultMaxPayload
}

// encode encodes a packet of the application and checks it against the limits of the parser
// and of the engine. Every packet that the application sends goes through it, whatever the
// transport of its session, which can change by an upgrade before the packet is written.
func (s *Server) encode(p parser.Packet) (group, error) {
	g, err := encodeGroup(p, s.limits)
	if err == nil {
		err = g.fits(s.carry)
	}
	return g, err
}

// accept starts the reader and the writer of each session until the Engine.IO server is
// closed.
func (s *Server) accept() {
	for {
		conn, err := s.engine.Accept()
		if err != nil {
			return
		}
		ses := newSession(s, conn.(engineConn))
		if !s.track(ses) {
			ses.end(reasonShutdown)
			continue
		}
		go ses.run(ses.write)
		go ses.run(ses.read)
	}
}

// track registers ses, unless shutdown has begun.
func (s *Server) track(ses *session) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return false
	}
	s.sessions[ses] = struct{}{}
	return true
}

// forget removes the closed session ses.
func (s *Server) forget(ses *session) {
	s.mu.Lock()
	delete(s.sessions, ses)
	s.mu.Unlock()
	s.engine.Remove(ses.conn.ID())
}

// lookup returns the registered namespace called name, or nil. open is false once shutdown
// has begun. A dynamic namespace is entered in that step: the caller calls leave.
func (s *Server) lookup(name string) (n *Namespace, open bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return nil, false
	}
	if c := s.namespaces[name]; c != nil && c.nsp != nil && c.nsp.registered.Load() {
		n = c.nsp
		s.enter(n.child)
	}
	return n, true
}

// recordedName returns name, which a client has sent, as the records have it: whole when a namespace of
// that name is registered, else without a payload.
func (s *Server) recordedName(name string) string {
	cut := withoutPayload(name)
	if cut == name {
		return name
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if c := s.namespaces[name]; c != nil && c.nsp != nil && c.nsp.registered.Load() {
		return name
	}
	return cut
}

// Namespace is the creating call. It returns the namespace called name, creating it with
// Options.Adapter on first use. "" is "/", and a name without the leading slash gets one.
//
// A registered namespace is returned whatever the state of ctx. A creation in progress is
// waited for, so concurrent calls for one name call the factory once and get the same
// namespace. When the factory fails, the error wraps its error and names the namespace,
// nothing is registered and a later call tries again.
//
// ctx bounds only the caller's wait: when it ends first, the call returns ctx.Err(), the
// creation goes on and its namespace is registered for a later call. A ctx that has
// already ended starts no creation and waits for none.
//
// A namespace that a rule of NamespaceFunc has created, or is creating, is returned too, and becomes
// permanent in the step that finds it: it is no longer removed when it is idle, and does not count
// towards DynamicNamespace.Max. That holds also when ctx ends while the call waits for the creation, but
// a call with a ctx that had ended before makes nothing permanent that it does not return. With another
// name the call creates an ordinary namespace, also when a rule matches the name. So what the call
// returns lives until the shutdown, whatever a client did first.
//
// Once Shutdown or Close has begun, a call returns an error that matches
// ErrNamespaceClosed, also for a registered namespace, and ctx.Err() too when ctx has
// ended. A creation in progress at that moment registers nothing: the server closes the
// adapter the factory returns before the waiting calls return, and an error the factory
// returns instead is matched as well. The ordering rules are in docs/ROADMAP.md, section
// 2.2 (Readiness).
func (s *Server) Namespace(ctx context.Context, name string) (*Namespace, error) {
	if s == nil || s.namespaces == nil {
		return nil, ErrNamespaceClosed
	}
	name = namespaceName(name)
	ended := ctx.Err()
	c := s.creation(name, ended == nil)
	if c == nil {
		return nil, s.refusal(ctx, ended)
	}
	select {
	case <-c.ready: // first alone: a registered namespace is returned even if ctx has ended
	default:
		select {
		case <-c.ready:
		case <-ctx.Done():
			return nil, s.refusal(ctx, ctx.Err())
		}
	}
	if c.err != nil {
		return nil, s.refusal(ctx, c.err)
	}
	return c.nsp, nil
}

// creation returns the creation of the namespace called name for a caller that waits for it or not. One
// that waits gets the one in progress, and a new one when there is none. The other gets only one that is
// registered. It returns nil without one and once shutdown has begun.
func (s *Server) creation(name string, waits bool) *creation {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return nil
	}
	c := s.namespaces[name]
	switch {
	case !waits && (c == nil || !isClosed(c.ready)):
		return nil
	case c == nil:
		c = s.startCreation(name, nil)
	case c.child != nil:
		c.child.keep()
	}
	return c
}

// startCreation starts the creation of the namespace called name, which has none; k is its state when
// a rule creates it. mu is held and shutdown has not begun.
func (s *Server) startCreation(name string, k *child) *creation {
	c := &creation{ready: make(chan struct{}), child: k, after: s.departing[name]}
	s.namespaces[name] = c
	s.running++
	go s.create(c, name)
	return c
}

// refusal completes err, the reason why Namespace returns no namespace: once shutdown has
// begun the result also matches ErrNamespaceClosed, and ctx.Err() when ctx has ended.
func (s *Server) refusal(ctx context.Context, err error) error {
	if !s.ending() {
		return err
	}
	if !errors.Is(err, ErrNamespaceClosed) {
		err = errors.Join(ErrNamespaceClosed, err)
	}
	if ended := ctx.Err(); ended != nil && !errors.Is(err, ended) {
		err = errors.Join(err, ended)
	}
	return err
}

// Count returns the number of open Engine.IO sessions on every transport: the client
// connections, not the namespace sockets. A session counts from its handshake until its
// connection is closed, so one that sends what is queued after Socket.Close or during Shutdown
// still counts, and one that has joined no namespace does too. It is 0 for a nil or zero Server.
func (s *Server) Count() int {
	if s == nil || s.engine == nil {
		return 0
	}
	return s.engine.Count()
}

// defaultPingTimeout is that of engineio.Options.
const defaultPingTimeout = time.Minute

// pingTimeout returns the ping timeout of the sessions, which bounds the drain of Socket.Close.
func (s *Server) pingTimeout() time.Duration {
	if t := s.opts.Engine.PingTimeout; t != 0 {
		return t
	}
	return defaultPingTimeout
}

// ending reports whether shutdown has begun.
func (s *Server) ending() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closing
}

// create calls the Setup of a dynamic namespace and the adapter factory and settles c with the
// result. It calls neither when shutdown began first.
func (s *Server) create(c *creation, name string) {
	n := newNamespace(s, name)
	n.child = c.child
	var adapter Adapter
	var err error
	// Deferred, because a factory that ends its goroutine does not return here.
	defer func() {
		// A panic of Setup or of the factory ends the process. Nothing else is done first: the code
		// that panics can hold a lock that a log handler or a hook needs.
		if cause := recover(); cause != nil {
			panic(cause)
		}
		s.settle(c, n, adapter, err)
	}()
	if c.after != nil {
		<-c.after // soon: an observer does not block
	}
	if s.ending() {
		return
	}
	if k := c.child; k != nil && k.rule.Setup != nil {
		err = errSetupExited
		if failure := k.rule.Setup(s.ctx, n); failure != nil {
			err = &spokenError{failure, failure.Error()}
			return
		}
		if err = nil; s.ending() {
			return
		}
	}
	err = errors.New("the adapter factory ended its goroutine")
	adapter, err = s.opts.Adapter(s.ctx, n)
	if err == nil && adapter == nil {
		err = errors.New("the adapter factory returned no adapter")
	}
	if err != nil {
		failure := err
		err = errors.New("the Error method of the error of the adapter factory ended its goroutine")
		err = &spokenError{failure, failure.Error()}
	}
}

var errAdapterExited = errors.New("the adapter ended its goroutine")

// spokenError is an error of the application with the text that it had when it was returned, so
// that its Error method, which is code of the application, runs once and in a known place.
type spokenError struct {
	error
	text string
}

func (e *spokenError) Error() string { return e.text }
func (e *spokenError) Unwrap() error { return e.error }

// settle ends the creation c of n with the result of the factory. Whether the adapter is
// registered or closed is decided under the lock that sets closing, so exactly one of
// settle and finish closes it. The creation stops counting as running in the step that
// wakes its callers, so a caller that then calls Shutdown finds it complete. It runs no code of
// the application, except the close of an adapter that is not registered.
func (s *Server) settle(c *creation, n *Namespace, adapter Adapter, err error) {
	var failed error
	if err != nil {
		failed = fmt.Errorf("socketio: namespace %q: %w", n.label(), err)
	}
	if failed == nil && s.register(c, n, adapter) {
		return
	}
	if s.fail(c, n, adapter, err, failed) {
		defer s.logging.leave()
		s.logFailure(n.name, failed)
	}
}

// logFailure logs why the dynamic namespace called name was not created, when no CONNECT does it.
func (s *Server) logFailure(name string, err error) {
	s.log.WarnContext(s.ctx, "socketio: unhandled error", "nsp", clip(withoutPayload(name), loggedName), "err", err)
}

// fail settles c without a namespace. It reports whether a dynamic namespace has failed for which no
// CONNECT waits any more: the caller then logs that and leaves logging. Else a CONNECT does (unheard).
func (s *Server) fail(c *creation, n *Namespace, adapter Adapter, err, failed error) (unheard bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		s.mu.Unlock()
		c.err = s.discard(n, adapter, err)
		s.mu.Lock()
	} else {
		c.err = failed
		delete(s.namespaces, n.name)
		if k := c.child; k != nil {
			if !k.permanent {
				k.rule.children--
			}
			c.failed = true
			if unheard = c.waits == 0; unheard {
				s.logging.enter()
			}
		}
	}
	s.settled(c)
	return unheard
}

// unheard ends the wait of a CONNECT task for c, which join has counted. reported tells that the task
// reports the failure of c. The result tells that c has failed and none has reported it, this task being
// the last: the caller then logs the failure. So a CONNECT that has ended for another reason, and whose
// hook still runs, does not count as one that reports.
func (s *Server) unheard(c *creation, reported bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	c.waits--
	c.heard = c.heard || reported
	return c.failed && !c.heard && c.waits == 0
}

// settled wakes the callers that wait for c. mu is held.
func (s *Server) settled(c *creation) {
	close(c.ready)
	s.running--
	if s.closing && s.running == 0 {
		close(s.idle)
	}
}

// register settles c with n, unless shutdown has begun. The observers learn of n before a CONNECT
// or a caller of Namespace finds it. From the first step on finish closes the adapter, also when
// shutdown begins between the two.
func (s *Server) register(c *creation, n *Namespace, adapter Adapter) bool {
	s.changes.boundary.RLock()
	defer s.changes.boundary.RUnlock()
	s.mu.Lock()
	open := !s.closing
	if open {
		n.adapter, c.nsp = adapter, n
	}
	s.mu.Unlock()
	if !open {
		return false
	}
	s.changes.report(Observation{Kind: ObserveNamespaceCreated, Info: n.info()})
	s.mu.Lock()
	defer s.mu.Unlock()
	n.registered.Store(true)
	if k := c.child; k != nil {
		k.nsp = n
		s.rest(k) // when every CONNECT has ended meanwhile
	}
	s.settled(c)
	return true
}

// discard closes the adapter of a creation that shutdown overtook and returns the error of
// that creation. adapter and err are nil when the factory was not called.
func (s *Server) discard(n *Namespace, adapter Adapter, err error) error {
	if err != nil {
		return fmt.Errorf("socketio: namespace %q: %w: %w", n.label(), ErrNamespaceClosed, err)
	}
	if adapter != nil {
		n.adapter = adapter // nobody else has n
		s.closeLast(n)
	}
	return fmt.Errorf("socketio: namespace %q: %w", n.label(), ErrNamespaceClosed)
}

// begin marks the start of shutdown and returns the open sessions; no session is added to
// them later. It then cancels the context of the adapter factories, so that a factory that
// sees the cancellation finds closing set when it returns, and closes the Engine.IO server,
// which ends accept and leaves the accepted sessions open. dropped is closed once that has
// returned: it closes a session that was not accepted yet, whose hook and records can block. Close
// waits for it; Shutdown waits for the count of Engine.IO, in which that session is.
func (s *Server) begin() (open []*session, dropped <-chan struct{}) {
	s.mu.Lock()
	if !s.closing {
		s.closing = true
		if s.running == 0 {
			close(s.idle)
		}
	}
	open = make([]*session, 0, len(s.sessions))
	for ses := range s.sessions {
		open = append(open, ses)
	}
	s.mu.Unlock()
	s.cancel()
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		_ = s.engine.Close() // always nil
	}()
	return open, closed
}

// Shutdown ends the server: from then on Namespace returns no namespace and ServeHTTP
// refuses new sessions. It ends every socket, without a DISCONNECT, so that a client which
// reconnects after a lost connection does so, and drops the packets that arrive later. It
// sends what is queued and closes each session as soon as its own queue is written, whatever
// the other sessions and the handlers do. It waits for the creations of namespaces in
// progress, whose context it cancels, including the close of an adapter that was returned
// late, and for the removals of dynamic namespaces, for the Match of a rule, the middleware, the
// OnConnect calls and the event handlers whose context it cancels, for every OnDisconnect call that
// is due, and for the functions of Hooks and of Engine.Hooks that report a handshake, a session, an
// upgrade, a CONNECT, an event or an end: each start has had its end when Shutdown returns nil. For
// those of Engine.IO there is one rule, with and without Engine.Hooks. Engine.IO counts each request
// that would open a session and finds the server open, until the request has returned, and each
// session, until its SessionClose hook and the record of its close have returned; Shutdown waits
// until that count is zero. So a handshake is either refused with 503 or awaited with its session,
// which the server closes when it opens, and Shutdown waits for the RequestChecker and the ConnInitor
// of a handshake, which run in that request, and for the log handler in the records of these hooks.
// It does not wait for the RequestChecker of a request of an open session. One of them that panics or
// ends its goroutine holds no later Shutdown. docs/OBSERVABILITY.md names the hooks that it does not
// wait for, such as those of a packet outside of an opening or an upgrade, and the time for which a
// client that does not read the answer to its handshake or to the probe of its upgrade holds
// Shutdown, Engine.WriteTimeout as a rule. Then it closes the adapters of the registered namespaces
// and waits for that. A client that waits for its CONNECT ack gets no answer and connects again as
// well.
//
// When ctx ends first, it ends the remaining sessions, discarding their queues, starts to
// close their connections and the adapters and returns an error matching ctx.Err() without
// waiting further, so an Adapter.Close, a hook or a log handler that blocks does not hold it.
// Every socket has ended by then. That Adapter.Close goes on, and a later Shutdown
// or Close waits for it and returns its error; a factory that returns later still has its
// adapter closed.
//
// A ctx that has ended is not an error when nothing is left that Shutdown would wait for, on a
// repeated call either: nothing is queued, no creation and no removal of a namespace is in progress,
// no CONNECT and none of the functions above is running, and no adapter of the application is left to
// close. A CONNECT ends a moment after its client has the answer, and a removal takes a moment with the
// in-memory adapter too, which has nothing to close. The connections are the exception: a call with a
// ctx that has already ended starts to close them and does not report that it has not waited for them
// and their hooks.
//
// Over polling a queue is written when the client polls. Called from a middleware, a callback, an event
// handler, one of these hooks, the RequestChecker of a handshake, a ConnInitor or the log handler in
// the record of one of these hooks, Shutdown waits for that function, so it returns when ctx ends.
//
// A nil error means that the queues were written to the connections, not that the clients
// have received them. Over websocket a close frame and a FIN follow the last message, and the
// socket stays open in the background to discard what the client still sends: until the client
// closes, at most 1 MiB and at most about a second. This goes on after Shutdown has returned. A
// client that is sending can lose messages it has not read yet when it sends more than that, or
// when the process exits right after Shutdown, because the connection is then reset.
//
// The error also carries the errors of the Adapter.Close calls that have returned. Shutdown is
// idempotent, may be called together with Close and closes each adapter once.
func (s *Server) Shutdown(ctx context.Context) error {
	if s == nil || s.namespaces == nil {
		return nil
	}
	// The close of a connection calls the hooks and the log handler of the application, so it has
	// a goroutine of its own. A ctx that has ended already leaves it no time and is no error.
	late := ctx.Err() != nil
	open, _ := s.begin()
	for _, ses := range open {
		if ses.startDrain(reasonShutdown) { // it does not wait for the queue
			go ses.end(reasonShutdown)
		}
	}
	err := wait(ctx, s.idle)
	for _, ses := range open {
		if ended := wait(ctx, ses.done); err == nil && (!late || ses.out.unsent()) {
			err = ended
		}
		if first, _ := ses.stop(reasonShutdown); first {
			go ses.hangUp(reasonShutdown)
		}
	}
	// Every socket has ended, so nothing of the application starts any more.
	if ended := wait(ctx, s.userCode.returned()); err == nil {
		err = ended
	}
	// Engine.IO counts the handshakes that it did not refuse and their sessions, also those that
	// the server never accepted, until their last hook and record have returned (eio.Settled).
	if ended := wait(ctx, eio.Settled(s.engine)); err == nil && !late {
		err = ended
	}
	_ = wait(ctx, s.logging.returned()) // a record that is late is no failure
	if ended := wait(ctx, s.finish()); err == nil {
		err = ended
	}
	_ = wait(ctx, s.logging.returned()) // that of a removal, whose adapter finish has waited for
	return errors.Join(err, s.adapterErrors())
}

// Close ends the server as Shutdown does, but discards what is queued and does not wait for
// adapter factories, the functions of a DynamicNamespace, middleware, callbacks, handlers and hooks
// that are running: their context is cancelled, and an adapter that a factory returns later is closed
// then. It ends every socket, one that another goroutine is ending included: its context is cancelled
// and it is in no room. Then it closes the adapters of the registered namespaces and returns after
// both, and after the close of the adapter of a dynamic namespace that is being removed, whose error
// goes to the log only, with the errors of the Adapter.Close calls that have returned. It has no time
// bound, so it waits for an Adapter.Close that blocks, and for a SessionClose hook or a log handler
// that blocks in the close of a connection that it closes itself; the sockets of all sessions have
// ended before. These are the connections of the sessions that the server had accepted, and of one
// that Engine.IO had opened and the server had not accepted yet. Close does not wait for a session
// whose upgrade is in progress, because Engine.IO reports its close on the goroutine of the upgrade,
// after UpgradeEnd, nor for a session that opens or that the server accepts while Close runs, which
// the server closes on another goroutine, nor for the connections that another call is closing: so a
// hook can call Close. A Shutdown that follows waits for all of them. Close is idempotent.
func (s *Server) Close() error {
	if s == nil || s.namespaces == nil {
		return nil
	}
	open, dropped := s.begin()
	var closing sync.WaitGroup
	for _, ses := range open {
		if first, _ := ses.stop(reasonShutdown); first {
			closing.Go(func() { ses.hangUp(reasonShutdown) })
		}
	}
	closing.Wait() // not for a session that another goroutine closes, whose hook can call Close
	<-dropped
	<-s.finish()
	return s.adapterErrors()
}

// finish starts to close the adapters of the registered namespaces, once, and returns a
// channel that is closed when all have returned, those of the removals in progress included. begin
// precedes it, so no namespace is registered after it has read them, and every session has ended, so
// no socket is in an adapter. The adapters are closed at the same time: one that blocks holds no
// other.
func (s *Server) finish() <-chan struct{} {
	s.teardown.Do(func() {
		var open []*Namespace
		s.mu.Lock()
		for _, c := range s.namespaces {
			if c.nsp == nil {
				continue
			}
			if c.child != nil {
				c.child.stop()
			}
			if _, ok := c.nsp.adapter.(*memoryAdapter); !ok { // that one has nothing to close
				open = append(open, c.nsp)
			}
		}
		s.mu.Unlock()
		removed := s.removals.returned()
		if len(open) == 0 && isClosed(removed) { // at once, so that an ended ctx of Shutdown is no error
			close(s.finished)
			return
		}
		var closing sync.WaitGroup
		for _, n := range open {
			closing.Go(func() { s.closeLast(n) })
		}
		go func() { closing.Wait(); <-removed; close(s.finished) }()
	})
	return s.finished
}

// adapterErrors returns the errors of the Adapter.Close calls that have returned.
func (s *Server) adapterErrors() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return errors.Join(s.closeErrs...)
}

// closeLast closes the adapter of n and keeps its error for Shutdown and Close.
func (s *Server) closeLast(n *Namespace) {
	if err := s.closeAdapter(n); err != nil {
		s.mu.Lock()
		s.closeErrs = append(s.closeErrs, err)
		s.mu.Unlock()
	}
}

// closeAdapter closes the adapter of n and returns its error. Adapter.Close and the Error method of
// that error are code of the application. They run without the lock and have a goroutine of their
// own, so that one that ends it with runtime.Goexit has failed and nobody waits for it.
func (s *Server) closeAdapter(n *Namespace) error {
	result := make(chan error, 1)
	go func() {
		wrap := func(err error) error { return fmt.Errorf("socketio: namespace %q: close adapter: %w", n.label(), err) }
		err := wrap(errAdapterExited)
		defer func() { result <- err }()
		if failure := n.adapter.Close(); failure != nil {
			err = wrap(failure)
		} else {
			err = nil
		}
	}()
	return <-result
}

// wait waits until done is closed or ctx ends. An ended ctx is an error only while done is
// open, whichever of the two the select sees.
func wait(ctx context.Context, done <-chan struct{}) error {
	select {
	case <-done:
		return nil
	case <-ctx.Done():
	}
	if isClosed(done) {
		return nil
	}
	return ctx.Err()
}

func isClosed(done <-chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}

var _ http.Handler = (*Server)(nil)

// ServeHTTP implements http.Handler: it is the Engine.IO endpoint of the server, whatever
// the path of the request. Clients use the path /socket.io/ by default.
//
// Once shutdown has begun, and on a nil or zero Server, a request that would open a session
// is answered 503 Service Unavailable. The Engine.IO hooks and records have it as a rejected
// handshake, except on a nil or zero Server. The requests of the open sessions are still served,
// so that polling clients receive what is queued.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s == nil || s.namespaces == nil {
		http.Error(w, "server shutting down", http.StatusServiceUnavailable)
		return
	}
	if s.ending() {
		_ = s.engine.Close() // begin may not have come to it yet; a closed one refuses a handshake
	}
	s.engine.ServeHTTP(w, r)
}
