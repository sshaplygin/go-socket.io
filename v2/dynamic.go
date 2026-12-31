package socketio

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// DynamicNamespace is a rule for the namespaces that the application has not created:
// Server.NamespaceFunc registers it, and a CONNECT of a client to a name that Match accepts creates
// the namespace, called a child of the rule. It is io.of(regexp) and io.of(function) of Node.
//
// A child has the adapter of Options.Adapter and lives until it was not in use for Idle. It is in use
// while it has a socket, a CONNECT that waits or runs, or a socket whose Namespace.OnDisconnect has not
// returned. Its adapter is then closed, and what the application has kept of it, a *Namespace,
// returns errors that match ErrNamespaceClosed. The next CONNECT to the name creates a new child.
// Server.Namespace makes a child permanent.
type DynamicNamespace struct {
	// Pattern names the rule in Server.DynamicNamespaces, Namespace.Pattern and the hooks, where it
	// stands for the names of all children: the nsp of a metric. It is required and unique, and has no
	// other meaning: the server matches nothing against it.
	Pattern string

	// Match reports whether the rule takes name, which the client has chosen: any string that begins
	// with a slash and is at most as long as Options.MaxEventBytes permits. Such a name can hold
	// credentials, when a client left out the comma behind the namespace, so match the whole name and
	// not its beginning. h has the credentials of the CONNECT in Auth. Match is required.
	//
	// It is called for a CONNECT to a name that is not registered, on the goroutine of that CONNECT and
	// at the same time as for others. ctx has the values of the context that Hooks.ConnectStart
	// returned, and ends with Options.ConnectTimeout, when the client leaves and when the server shuts
	// down. A Match that ends its goroutine with runtime.Goexit refuses the client.
	//
	// It does not authorize a client to join: it is not asked for a child that exists already. That is
	// the work of the middleware that Setup registers with Namespace.Use. A client that the middleware
	// rejects has created the child all the same (Max).
	//
	// Match has to refuse the namespace of the Admin UI, as an AdapterFactory that registers callbacks
	// on every namespace has to leave it out: otherwise a client could create it before Admin.Start.
	Match func(ctx context.Context, name string, h Handshake) bool

	// Setup registers the middleware, the callbacks and the event handlers of the child n, before the
	// AdapterFactory gets it and before a client is connected to it. The rules for an AdapterFactory
	// apply: ctx is that of the server and ends when Shutdown or Close begins, n has no adapter yet, so
	// Setup does not broadcast on it, and it does not call Server.Namespace for the name of n, which
	// would wait for itself. The clients that connect to one name at the same time share one call. After
	// an error, which the server logs and Hooks.ConnectEnd gets, they are refused with the message
	// "internal error", nothing is registered and the next CONNECT calls Setup again. The server adds the
	// name up to the first brace to the error, because it can hold credentials (Match). A panic is not
	// recovered and ends the process, as one of the AdapterFactory. Nil registers nothing.
	Setup func(ctx context.Context, n *Namespace) error

	// Max bounds the children at a time, those being created included and the permanent ones not. A
	// CONNECT that would need one more is refused as one to an unknown namespace. Every name that Match
	// accepts takes a place until its child is removed, also when the middleware then rejects the
	// client: one client can fill Max with such names, and new names of the rule are then refused for
	// everyone. Let Match accept only the names that exist in the application, or use the credentials,
	// when that matters. The default is 1000; a negative value is an error.
	//
	// A child that was removed takes no place, also while the Close of its adapter runs. So Max does not
	// bound the adapters: while Close takes long, up to Max more children can reach it in each Idle, by
	// one client that connects and leaves. How long Close takes is what bounds them.
	Max int

	// Idle is the time after which a child that is not in use is removed. The default is one minute; with
	// a negative value a child stays until the server shuts down.
	Idle time.Duration
}

// The defaults of DynamicNamespace.
const (
	defaultMaxChildren = 1000
	defaultIdle        = time.Minute
)

// rule is a registered DynamicNamespace, with its defaults applied.
type rule struct {
	DynamicNamespace
	children int // that count towards Max; Server.mu guards it
}

// child is the state of a namespace that a rule has created, from the start of its creation on.
// Server.mu guards all but rule, which never changes. So an arriving CONNECT, which finds the namespace
// and enters it in one step, and the removal exclude each other.
type child struct {
	rule      *rule
	nsp       *Namespace // once it is registered
	permanent bool       // Server.Namespace has returned it: no longer removed, nor counted towards Max
	users     int        // CONNECTs that wait or run, and sockets until their last callback has returned
	turn      int        // counts the starts of a use, so that a timer which has fired too late does nothing
	timer     *time.Timer
}

var errSetupExited = errors.New("the Setup of the dynamic namespace ended its goroutine")

// NamespaceFunc registers a rule for the namespaces that the application has not created. A CONNECT
// goes to the registered namespace of its name, whether the application or a rule has created it. When
// there is none, the rules are asked in the order of their registration, and the first whose Match
// returns true creates it. When none does, the client is refused as without a rule, with the message
// "Invalid namespace". A rule applies to the CONNECTs that arrive after NamespaceFunc has returned, and
// cannot be removed.
//
// Match, Setup and the AdapterFactory run before the middleware of the client, in the same place of
// Options.MaxConcurrentConnects and within the same Options.ConnectTimeout. A Setup or an AdapterFactory
// that takes longer goes on, and a later client finds the namespace.
//
// NamespaceFunc returns an error for an empty Pattern or one that is registered already, a nil Match and
// a negative Max, and one that matches ErrNamespaceClosed once Shutdown or Close has begun.
func (s *Server) NamespaceFunc(d DynamicNamespace) error {
	if s == nil || s.namespaces == nil {
		return ErrNamespaceClosed
	}
	switch {
	case d.Pattern == "":
		return errors.New("socketio: a dynamic namespace needs a Pattern")
	case d.Match == nil:
		return fmt.Errorf("socketio: dynamic namespace %q: nil Match", d.Pattern)
	case d.Max < 0:
		return fmt.Errorf("socketio: dynamic namespace %q: Max must not be negative", d.Pattern)
	}
	d.Max = cmp.Or(d.Max, defaultMaxChildren)
	d.Idle = cmp.Or(d.Idle, defaultIdle)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return ErrNamespaceClosed
	}
	rules := slices.Clone(s.dynamic())
	if slices.ContainsFunc(rules, func(r *rule) bool { return r.Pattern == d.Pattern }) {
		return fmt.Errorf("socketio: dynamic namespace %q: the Pattern is already registered", d.Pattern)
	}
	rules = append(rules, &rule{DynamicNamespace: d})
	s.rules.Store(&rules)
	return nil
}

// dynamic returns the rules in the order of their registration. Nobody changes the result.
func (s *Server) dynamic() []*rule {
	if rules := s.rules.Load(); rules != nil {
		return *rules
	}
	return nil
}

// DynamicNamespaces returns the namespaces that the rule called pattern has created on this server and
// that are registered, sorted by name, those included that Server.Namespace has made permanent. A
// broadcast to all of them, io.of(regexp).emit() in Node, is a loop over the result. One that is removed
// meanwhile returns an error that matches ErrNamespaceClosed. There is none for a pattern that is not
// registered and for a nil or zero Server.
func (s *Server) DynamicNamespaces(pattern string) []*Namespace {
	if s == nil || s.namespaces == nil {
		return nil
	}
	return slices.DeleteFunc(s.registered(), func(n *Namespace) bool {
		return n.child == nil || n.child.rule.Pattern != pattern
	})
}

// Pattern returns DynamicNamespace.Pattern of the rule that has created the namespace, or "" for one
// that the application has created and for a nil Namespace. An adapter with a broker puts it into
// AdapterMessage.Pattern.
func (n *Namespace) Pattern() string {
	if n == nil || n.child == nil {
		return ""
	}
	return n.child.rule.Pattern
}

// enter counts a use of k, which is nil for an ordinary namespace. mu is held, since the step that has
// found the namespace.
func (s *Server) enter(k *child) {
	if k == nil {
		return
	}
	k.users++
	k.turn++
	k.stop()
}

// leave ends a use that enter has counted. The caller holds no lock but that of a session.
func (s *Server) leave(k *child) {
	if k == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	k.users--
	s.rest(k)
}

// rest starts the time after which k is removed, unless it is in use or stays. mu is held.
func (s *Server) rest(k *child) {
	if s.closing || k.nsp == nil || k.permanent || k.users > 0 || k.rule.Idle < 0 {
		return
	}
	turn := k.turn
	k.timer = time.AfterFunc(k.rule.Idle, func() { s.remove(k, turn) })
}

func (k *child) stop() {
	if k.timer != nil {
		k.timer.Stop()
		k.timer = nil
	}
}

// keep makes k permanent. Server.mu is held.
func (k *child) keep() {
	if !k.permanent {
		k.permanent = true
		k.rule.children--
		k.stop()
	}
}

// join returns the creation of the namespace called name for a CONNECT that r has matched, and enters
// it: the one that there is, whoever has started it, or a new one of r. A CONNECT that gets no namespace
// from it calls unheard. The error matches ErrNamespaceClosed once shutdown has begun, else
// ErrUnknownNamespace, when r has no place.
func (s *Server) join(name string, r *rule) (*creation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return nil, ErrNamespaceClosed
	}
	c := s.namespaces[name]
	if c == nil {
		if r.children >= r.Max {
			return nil, fmt.Errorf("%w: the dynamic namespace %q has %d children", ErrUnknownNamespace, r.Pattern, r.children)
		}
		r.children++
		// A copy, because the name is a part of the CONNECT, which it would hold in memory.
		c = s.startCreation(strings.Clone(name), &child{rule: r})
	}
	s.enter(c.child)
	c.waits++
	return c, nil
}

// remove removes k, which has not been in use since turn, and closes its adapter. It runs on a
// goroutine of its own. Shutdown and Close wait for the close, and Shutdown for the record of its error.
func (s *Server) remove(k *child, turn int) {
	if !s.unregister(k, turn) {
		return
	}
	var err error
	if _, ok := k.nsp.adapter.(*memoryAdapter); !ok { // that one has nothing to close
		err = s.closeAdapter(k.nsp)
	}
	if err == nil {
		s.removals.leave()
		return
	}
	s.logging.enter()
	defer s.logging.leave()
	s.removals.leave() // before the record, whose handler can call Close
	s.log.WarnContext(s.ctx, "socketio: unhandled error", "nsp", clip(k.nsp.name, loggedName), "err", err)
}

// unregister takes k out of the namespaces, unless it is in use again, stays or shutdown has begun, and
// counts the removal. That is decided under the lock that sets closing, so exactly one of remove and
// finish closes the adapter. Every socket of k has left the adapter and was reported, because its use
// ends after that. The next creation of the name waits for the report (Server.create).
func (s *Server) unregister(k *child, turn int) bool {
	s.changes.boundary.RLock()
	defer s.changes.boundary.RUnlock()
	n, reported := k.nsp, make(chan struct{})
	s.mu.Lock()
	if s.closing || k.permanent || k.users > 0 || k.turn != turn {
		s.mu.Unlock()
		return false
	}
	n.removed.Store(true) // before registered, for Namespace.ready
	n.registered.Store(false)
	delete(s.namespaces, n.name)
	s.departing[n.name] = reported
	k.rule.children--
	s.removals.enter()
	s.mu.Unlock()
	s.changes.report(Observation{Kind: ObserveNamespaceRemoved, Info: n.info()})
	s.mu.Lock()
	delete(s.departing, n.name)
	s.mu.Unlock()
	close(reported)
	return true
}

// label is the name of n in the text of an error. A client has chosen that of a dynamic namespace, and
// one that was not created can have credentials in it (withoutPayload).
func (n *Namespace) label() string {
	if n.child == nil || n.registered.Load() || n.removed.Load() {
		return n.name
	}
	return clip(withoutPayload(n.name), loggedName)
}

// info identifies n for the hooks and observers.
func (n *Namespace) info() SocketInfo { return SocketInfo{Namespace: n.name, Pattern: n.Pattern()} }

// search is the part of a CONNECT task before its namespace is known: the CONNECT asks for a name that
// was not registered when its task started, on a server with rules. In the session it stands for the
// socket, which the application does not get before the namespace exists. session.mu guards the state.
//
// The CONNECT is pending as one with a socket is: a CONNECT, a DISCONNECT, the deadline or the end of
// the session ends the search (endSearch), or it gives the namespace to its socket (settleSearch).
type search struct {
	s        *Socket // of which only ses, auth, created, ctx and cancel are set before found
	name     string
	reserved int // bytes of the answer
	state    searchState
	reason   string // of the end

	child *child // whose use the task holds until found; only the task uses it
}

type searchState int

const (
	searching searchState = iota
	found                 // the socket has the namespace, and all else is decided there
	ended
)

// endSearch ends q, which has not ended, for reason or for that of its session, and queues answer, if
// any, unless the session has begun to end. mu is held.
func (ses *session) endSearch(q *search, reason string, answer *group) {
	if ses.state != sessionOpen {
		reason = ses.reason
	}
	q.state, q.reason = ended, reason
	delete(ses.searches, q.name)
	ses.authBytes -= len(q.s.auth) + len(q.name)
	var groups []group
	if answer != nil && ses.state == sessionOpen {
		groups = append(groups, *answer)
	}
	ses.out.settle(1, q.reserved, groups...)
	q.s.cancel()
}

// rejectSearch ends q with a CONNECT_ERROR, unless it has ended or found its namespace, and returns the
// state in which it was.
func (ses *session) rejectSearch(q *search, reason, message string) searchState {
	answer, _ := rejection(q.name, message, nil)
	ses.mu.Lock()
	defer ses.mu.Unlock()
	was := q.state
	if was == searching {
		ses.endSearch(q, reason, &answer)
	}
	return was
}

// settleSearch gives n to the socket of q, unless q has ended. The socket captures the callbacks then
// and takes the place of q in the session, with its reservation.
func (ses *session) settleSearch(q *search, n *Namespace) bool {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if q.state != searching {
		return false
	}
	q.state = found
	delete(ses.searches, q.name)
	ses.authBytes -= len(q.name)
	q.s.attach(n)
	q.s.kept, q.s.keptBytes = 1, q.reserved
	ses.sockets[q.name] = q.s
	return true
}

// searchState returns the state of q and the reason of its end.
func (ses *session) searchState(q *search) (searchState, string) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return q.state, q.reason
}

// seek finds the namespace of the CONNECT and goes on with the steps of its socket. When it returns
// without one, or a function of the application has ended the goroutine, the search has ended or err and
// message are the refusal.
func (t *connectTask) seek() {
	q, ses := t.q, t.s.ses
	n, open := ses.srv.lookup(q.name) // it can be registered since the CONNECT arrived
	if n != nil {
		q.child = n.child
	} else if open {
		n, open = t.create(q)
	}
	switch {
	case !open:
		// Shutdown has begun and may not have reached this session. The client gets no answer, so
		// that it connects again (session.connect).
		ses.drain(reasonShutdown)
	case n != nil && ses.settleSearch(q, n):
		t.steps = t.socketSteps()
	}
}

// create asks the rules and waits for the namespace that the first match gives. open is false once
// shutdown has begun.
func (t *connectTask) create(q *search) (n *Namespace, open bool) {
	r := t.match(q)
	if r == nil {
		return nil, true
	}
	t.matched, t.pattern = true, r.Pattern
	c, err := t.s.ses.srv.join(q.name, r)
	if err != nil {
		t.err = err
		return nil, !errors.Is(err, ErrNamespaceClosed)
	}
	q.child, t.creation = c.child, c
	if c.child != nil { // of an earlier rule, perhaps
		t.pattern = c.child.rule.Pattern
	}
	t.message = messageInternal
	select {
	case <-c.ready:
	case <-t.ctx.Done():
		t.expire(t.ctx)
		return nil, true
	}
	if c.err != nil {
		t.err = c.err
		return nil, !t.s.ses.srv.ending()
	}
	return c.nsp, true
}

// messageInternal is the message of the CONNECT_ERROR for a Setup or an AdapterFactory that has failed,
// whose error the client does not get.
const messageInternal = "internal error"

// match returns the first rule whose Match accepts the name, or nil.
func (t *connectTask) match(q *search) *rule {
	t.message = ErrUnknownNamespace.Error()
	t.err = unmatched(errCallbackExited) // unless each Match returns
	for _, r := range t.s.ses.srv.dynamic() {
		matches := r.Match(t.ctx, q.name, t.s.Handshake())
		// A Match that returns after the deadline has not matched. The timer of ctx ends the search on a
		// goroutine of its own, which can come later than this one: ConnectEnd would then have the Pattern
		// in place of ErrUnknownNamespace.
		t.expire(t.ctx)
		if state, _ := t.s.ses.searchState(q); state != searching {
			return nil
		}
		if matches {
			return r
		}
	}
	t.err = ErrUnknownNamespace
	return nil
}

// unmatched returns the error of a CONNECT that ended for cause before a rule matched: a client has
// chosen its name, which metrics must not have.
func unmatched(cause error) error { return fmt.Errorf("%w: %w", ErrUnknownNamespace, cause) }

// refuse answers a CONNECT that has found no namespace. When its creation has failed, a CONNECT that is
// refused for that logs it (logRefused), else the last one that has waited for it, here, before a hook.
func (t *connectTask) refuse() {
	srv := t.s.ses.srv
	t.rejected = t.s.ses.rejectSearch(t.q, reasonServerDisconnect, t.message) == searching
	if t.creation != nil && srv.unheard(t.creation, t.rejected) {
		srv.logFailure(t.q.name, t.creation.err)
	}
}

func (t *connectTask) logRefused() {
	if t.rejected {
		t.s.ses.srv.log.WarnContext(t.ctx, "socketio: unhandled error",
			"sid", t.s.ses.conn.ID(), "nsp", clip(withoutPayload(t.q.name), loggedName), "err", t.err)
	}
}

// searchResult is result for a CONNECT that has found no namespace.
func (t *connectTask) searchResult(reason string) (err error) {
	switch {
	case t.rejected:
		return t.err
	case reason == reasonConnectTimeout:
		err = context.DeadlineExceeded
	default:
		err = fmt.Errorf("%w: %s", ErrSocketClosed, reason)
	}
	if !t.matched {
		err = unmatched(err)
	}
	return err
}
