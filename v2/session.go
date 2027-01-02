package socketio

import (
	"context"
	"errors"
	"io"
	"math"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// The reasons for which this layer ends a socket (docs/ROADMAP.md, 2.3 Disconnect
// reasons). The sockets of a session that Engine.IO ended get its engineio.CloseReason.
const (
	reasonTransportClose   = DisconnectReasonTransportClose
	reasonTransportError   = DisconnectReasonTransportError
	reasonParseError       = DisconnectReasonParseError
	reasonShutdown         = DisconnectReasonShutdown
	reasonWriteBufferFull  = DisconnectReasonWriteBufferFull
	reasonHandlerQueueFull = DisconnectReasonHandlerQueueFull
	reasonConnectTimeout   = DisconnectReasonConnectTimeout
	reasonServerDisconnect = DisconnectReasonServerDisconnect
	reasonClientDisconnect = DisconnectReasonClientDisconnect
)

// Violations of the state of a namespace (docs/ROADMAP.md, 2.3 Packets by state).
var (
	errBeforeConnect = errors.New("socketio: packet before the first CONNECT")
	errConnected     = errors.New("socketio: CONNECT for a connected namespace")
	errNotConnected  = errors.New("socketio: DISCONNECT for a namespace that is not connected")
	errConnectError  = errors.New("socketio: CONNECT_ERROR from a client")
)

// loggedName bounds the bytes of a namespace name that the peer chose in a log record.
const loggedName = 256

// engineConn is what engineio.Server.Accept returns.
type engineConn interface {
	engineio.Conn
	engineio.BatchWriter
	engineio.Lifecycle
}

type sessionState int

const (
	// sessionOpen: packets are handled, sockets connect and send.
	sessionOpen sessionState = iota
	// sessionDraining: the sockets have ended or are being ended, an inbound packet is
	// dropped and closes nothing, no CONNECT task starts, and the writer sends what is
	// queued and then ends the session.
	sessionDraining
	// sessionClosed: the queue is discarded and the transport is closed or being closed.
	sessionClosed
)

// session is one Engine.IO session: its reader, its writer, its outbound queue and its
// namespace sockets. The state moves forward only, from open to closed directly or through
// draining.
//
// Lock order: Socket.mu, then either session.mu and under it, one at a time, outbound.mu,
// userCode.mu, Namespace.mu and, for a dynamic namespace, Server.mu, or Server.changes.boundary and
// under it, one at a time, the locks of an adapter, of an Observer, Namespace.mu and Server.mu. The
// last two are also taken without the boundary, and nothing is locked under them, except userCode.mu
// under Server.mu. Nothing of the application runs under these locks, except the four adapter methods
// that the Adapter documentation names and Observer.Notify.
//
// A log handler, also in LoggingHooks, and the WriteBufferFull hook of a session that has ended are
// the only code of the application that runs on the reader. A log handler that blocks delays the
// heartbeat of its session (Options.Logger).
type session struct {
	srv    *Server
	conn   engineConn // its HandshakeRequest is the request that opened the session
	ctx    context.Context
	cancel context.CancelFunc
	out    *outbound
	done   chan struct{} // closed once the sockets have ended and the transport is closed

	greeted bool // a CONNECT arrived; only the reader uses it

	mu        sync.Mutex
	state     sessionState
	reason    string             // of the end, "" while open; the first cause
	farewells bool               // Socket.Close ends the session: each connected socket gets a DISCONNECT
	limit     *time.Timer        // of the drain of Socket.Close, nil for any other end
	sockets   map[string]*Socket // by namespace, from the start of the CONNECT task; a socket leaves once it has ended
	searches  map[string]*search // of the CONNECT tasks that have no namespace yet, by the name; nil before the first

	// The CONNECT tasks (session.connect).
	waiting   []*waitingConnect    // in the order of arrival, at most maxWaiting
	tasks     map[*Socket]struct{} // at most Options.MaxConcurrentConnects
	authBytes int                  // of waiting and of the pending sockets, and unregistered names; at most HandlerQueueBytes

	// Goroutines that run code of the application and that nothing else bounds. One counts from its
	// start on, not from the go statement: what a client sends at once can come to more of them than
	// the bound before the first one runs, and most return at once.
	outlived int // sockets that have ended and whose worker has not, at most maxOutlived
	refused  int // CONNECT_ERRORs without a task whose hooks run, at most maxWaiting
}

// maxOutlived bounds session.outlived while the session is open. Without it a client could
// add one running handler with each CONNECT, event and DISCONNECT.
const maxOutlived = 64

var (
	errEndedSockets  = errors.New("socketio: the handlers of too many ended sockets still run")
	errSessionExited = errors.New("socketio: a hook or log handler ended the goroutine of the session")
)

func newSession(srv *Server, conn engineConn) *session {
	ses := &session{
		srv: srv, conn: conn,
		out:     newOutbound(srv.opts.OutboundQueueGroups, srv.opts.OutboundQueueBytes),
		done:    make(chan struct{}),
		sockets: make(map[string]*Socket),
		tasks:   make(map[*Socket]struct{}),
	}
	ses.ctx, ses.cancel = context.WithCancel(conn.LifetimeContext())
	return ses
}

// end closes the session for reason and discards its queue. The first cause wins: the reason of
// a drain, then the one Engine.IO has recorded, then reason. When end returns, every socket of
// the session has ended, those that another goroutine was ending included.
//
// It reports whether this call ended the session for reason, so that one caller logs it. A
// parse error does not end a draining session. The caller holds no lock.
func (ses *session) end(reason string) bool {
	first, own := ses.stop(reason)
	if first {
		ses.hangUp(reason)
	}
	return own
}

// stop is the part of end that runs no code of the application: Server.Shutdown and Server.Close
// end the sockets of every session with it, whatever a hook or a log handler does. The caller
// that gets first then calls hangUp. own is the result of end.
func (ses *session) stop(reason string) (first, own bool) {
	ses.mu.Lock()
	if ses.state == sessionDraining && reason == reasonParseError {
		ses.mu.Unlock()
		return false, false
	}
	first, own = ses.state != sessionClosed, ses.settle(reason)
	ses.state = sessionClosed
	if ses.limit != nil {
		ses.limit.Stop()
	}
	ses.mu.Unlock()

	ses.out.close()
	ses.endSockets()
	if !first {
		return false, false
	}
	ses.cancel()
	return true, own
}

// hangUp closes the connection of the session that stop has closed for reason, once. It calls the
// SessionClose hook of Engine.IO and log handlers, which can block.
func (ses *session) hangUp(reason string) {
	// Shutdown waits for these two. A log handler that ends its goroutine with runtime.Goexit
	// in the record of the close does not hinder them.
	defer close(ses.done)
	defer ses.srv.forget(ses)
	if err := ses.conn.CloseWithReason(engineReason(reason)); err != nil {
		ses.srv.log.DebugContext(ses.conn.LifetimeContext(), "socketio: session close failed", "sid", ses.conn.ID(), "err", err)
	}
}

// engineReason returns the reason that Engine.IO gets for a session that ends for reason.
func engineReason(reason string) string {
	switch reason {
	case reasonWriteBufferFull, reasonHandlerQueueFull, reasonServerDisconnect:
		return string(engineio.CloseForced)
	}
	return reason
}

// drain ends the sockets of an open session for reason and lets the writer close the session
// once the queue is written, or closes it at once when nothing is queued. For Socket.Close,
// whose reason is reasonServerDisconnect, each connected socket queues a DISCONNECT, and the
// session closes after the ping timeout at the latest; for Server.Shutdown the client gets no
// DISCONNECT, and Shutdown bounds the time. Engine.IO keeps the reason too: a client that
// reads its last DISCONNECT closes the connection itself.
//
// Between the start of the drain and its last DISCONNECT the queue is sealed, so no sender
// overflows it, and not finished, so the writer does not end the session.
//
// It returns when the sockets have ended. On a session that no longer is open it does only
// that. The caller holds no lock.
func (ses *session) drain(reason string) {
	if ses.startDrain(reason) {
		ses.end(reason)
	}
}

// startDrain is drain without the close of a session that has nothing queued: it reports that the
// caller has to end the session. It runs no code of the application.
func (ses *session) startDrain(reason string) (empty bool) {
	ses.mu.Lock()
	began := ses.state == sessionOpen
	if began {
		if ses.settle(reason) {
			ses.conn.SetCloseReason(engineReason(reason))
		}
		ses.state = sessionDraining
		ses.out.seal()
		if reason == reasonServerDisconnect {
			ses.farewells = true
			ses.limit = time.AfterFunc(ses.srv.pingTimeout(), func() { ses.end(reason) })
		}
	}
	ses.mu.Unlock()

	ses.endSockets()
	return began && ses.out.finish()
}

// settle records the reason of the end unless there is one, and reports whether it is
// reason. mu is held.
func (ses *session) settle(reason string) bool {
	if ses.reason != "" {
		return false
	}
	if cause := ses.conn.CloseReason(); cause != "" {
		ses.reason = cause
		return false
	}
	ses.reason = reason
	return true
}

// endSockets ends the sockets of a session that registers no more of them, and the CONNECTs
// that wait. A socket leaves the map after it has left the adapter, so one that another
// goroutine is ending is found here and waited for.
func (ses *session) endSockets() {
	ses.mu.Lock()
	reason, farewells := ses.reason, ses.farewells
	for len(ses.waiting) > 0 {
		ses.withdraw(len(ses.waiting) - 1)
	}
	for _, q := range ses.searches {
		ses.endSearch(q, reason, nil)
	}
	open := make([]*Socket, 0, len(ses.sockets))
	for _, s := range ses.sockets {
		open = append(open, s)
	}
	ses.mu.Unlock()
	for _, s := range open {
		if farewells {
			s.leave(reason)
		} else {
			s.end(reason)
		}
	}
}

// fail ends the session because of err, which concerns the namespace nsp ("" when it is not
// known), and logs err unless the session had already ended. An overflow of the outbound queue
// has a hook instead (overflow).
func (ses *session) fail(reason, nsp string, err error) {
	if !ses.end(reason) {
		return
	}
	args := []any{"sid", ses.conn.ID()}
	if nsp != "" {
		args = append(args, "nsp", clip(nsp, loggedName))
	}
	ses.srv.log.WarnContext(ses.conn.LifetimeContext(), "socketio: unhandled error", append(args, "err", err)...)
}

// overflow ends the session because its outbound queue is full, and calls the WriteBufferFull
// hook, whose record is that of the error, unless the session had already ended. s has the
// socket or the namespace whose packet did not fit. Shutdown can find the session ended before the
// hook starts, so the hook is counted before.
func (ses *session) overflow(s SocketInfo) {
	ses.srv.userCode.enter()
	defer ses.srv.userCode.leave()
	if ses.end(reasonWriteBufferFull) {
		ses.srv.hooks.WriteBufferFull(ses.conn.LifetimeContext(), s)
	}
}

// release frees the namespace of s, which ends, returns what a pending s has reserved and
// queues farewell, if any, in one step: a CONNECT that the client sends on reading the
// farewell finds the namespace free, and no packet of the next socket precedes the farewell
// of s.
//
// The end of the session comes before the farewell: a pending CONNECT then gets no answer, and
// a connected socket a DISCONNECT only when Socket.Close ends the session.
//
// It counts s in outlived when its worker has started, and reports whether that is one too many
// (counts), for which the caller ends the session. A worker that starts later counts s itself
// (Socket.started).
func (ses *session) release(s *Socket, farewell *group) (crowded bool) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	delete(ses.sockets, s.nsp.name)
	crowded = ses.counts(s)
	var groups []group
	if farewell != nil && (ses.state == sessionOpen || ses.farewells && s.acked) {
		groups = append(groups, *farewell)
	}
	if s.acked {
		ses.out.settle(0, 0, groups...)
		return crowded
	}
	ses.authBytes -= len(s.auth)
	ses.out.settle(s.kept, s.keptBytes, groups...)
	return crowded
}

// counts counts s, which ends or has ended, in outlived when its worker runs code of the
// application, and reports whether that is one too many for an open session. The bound does not
// cut a drain short. The locks of s and ses are held.
func (ses *session) counts(s *Socket) (crowded bool) {
	if !s.running || s.logsOnly {
		return false
	}
	s.outlived = true
	ses.outlived++
	return ses.state == sessionOpen && ses.outlived > maxOutlived
}

// outlives is counts for a socket whose worker starts after its end. The lock of s is held.
func (ses *session) outlives(s *Socket) (crowded bool) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	return ses.counts(s)
}

// workerReturned takes a socket that counts has counted out of outlived.
func (ses *session) workerReturned() {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	ses.outlived--
}

// run runs loop, which is read or write. A log handler or a hook of Engine.IO can end the goroutine
// with runtime.Goexit there. Nobody else reads or writes, so the session then ends.
func (ses *session) run(loop func()) {
	returned := false
	defer func() {
		if returned {
			return
		}
		// A panic of the application ends the process. Nothing else is done first.
		if cause := recover(); cause != nil {
			panic(cause)
		}
		ses.fail(reasonTransportError, "", errSessionExited)
	}()
	loop()
	returned = true
}

// read is the only reader of the connection. It runs until the connection ends, also while
// the session drains, because the heartbeat needs it. It never waits for a sender, the
// writer or a socket's user.
func (ses *session) read() {
	assembler, err := parser.NewAssembler(ses.srv.limits)
	if err != nil { // Options.Normalize admits no such limit
		ses.fail(reasonParseError, "", err)
		return
	}
	var expiry *time.Timer // of the binary message being assembled
	defer func() {
		if expiry != nil {
			expiry.Stop()
		}
	}()
	for {
		ft, data, r, err := ses.next()
		if err != nil {
			ses.end(reasonTransportClose) // Engine.IO has recorded the actual reason
			return
		}
		var p parser.Packet
		var complete bool
		if ft == frame.Binary {
			p, complete, err = assembler.Binary(data)
		} else {
			p, complete, err = assembler.Text(data)
		}
		// The assembler has copied data, which may be that of the connection until now.
		if r.Close() != nil {
			ses.end(reasonTransportClose)
			return
		}
		deadline, pending := assembler.Deadline()
		if !pending && expiry != nil {
			expiry.Stop()
			expiry = nil
		} else if pending && expiry == nil {
			expiry = time.AfterFunc(time.Until(deadline), func() {
				ses.fail(reasonParseError, "", parser.ErrAttachmentTimeout)
			})
		}
		if complete {
			err = ses.handle(p)
		}
		if err != nil {
			// The next read then fails, unless the session drains: it drops this packet.
			ses.fail(reasonParseError, ses.srv.recordedName(p.Namespace), limitError(err))
		}
	}
}

// next returns the next message, cut one byte above Options.MaxEventBytes, which is enough
// for the parser to reject it. No message reaches the largest int64, so that limit needs no
// byte above it. The caller closes the reader of the message. Until then it may read the
// data, which it must not change: a connection of package engineio that holds a message in
// one piece lends it, so that it is not read into a second buffer.
func (ses *session) next() (frame.Type, []byte, io.Closer, error) {
	ft, r, err := ses.conn.NextReader()
	if err != nil {
		return 0, nil, nil, err
	}
	limit := int64(ses.srv.opts.MaxEventBytes)
	if limit < math.MaxInt64 {
		limit++
	}
	if held, ok := r.(interface{ PacketData() []byte }); ok {
		if data := held.PacketData(); data != nil {
			if int64(len(data)) > limit {
				data = data[:limit]
			}
			return ft, data, r, nil
		}
	}
	data, err := io.ReadAll(io.LimitReader(r, limit))
	if err = errors.Join(err, r.Close()); err != nil {
		return 0, nil, nil, err
	}
	return ft, data, nopCloser{}, nil
}

// nopCloser is the reader of a message that is closed.
type nopCloser struct{}

func (nopCloser) Close() error { return nil }

// handle does what the state of the namespace of p on this session demands. An error is a
// violation of the protocol, which closes the session with a parse error.
func (ses *session) handle(p parser.Packet) error {
	if p.Type == parser.Connect {
		ses.greeted = true
		return ses.connect(p)
	}
	state, s, waited := ses.receiver(p)
	switch {
	case state != sessionOpen:
		return nil
	case s == nil && !ses.greeted:
		return errBeforeConnect
	case p.Type == parser.ConnectError: // only a server sends it; Node closes the session too
		return errConnectError
	case s == nil && p.Type == parser.Disconnect:
		if !waited {
			return errNotConnected
		}
	case s == nil: // its CONNECT waits, or it has crossed the DISCONNECT of the server
		ses.dropped(p)
	case p.Type == parser.Disconnect:
		// The client answers an end that the server has begun as it answers a finished one:
		// it ignores the ack of a CONNECT that follows, so no socket may open for it. A
		// socket whose CONNECT is pending ends without an answer.
		if !s.end(reasonClientDisconnect) {
			return errNotConnected
		}
		s.drainRecorded()
	default:
		s.receive(p)
	}
	return nil
}

// receiver returns the state of the session and the socket of the namespace of p, or that the
// CONNECT for this namespace waits, for its slot or for its namespace. A DISCONNECT ends such a one in
// the same step, so the CONNECT is either ended here or a socket that the caller ends.
func (ses *session) receiver(p parser.Packet) (state sessionState, s *Socket, waits bool) {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	s, q, place := ses.lookup(p.Namespace)
	if p.Type == parser.Disconnect {
		if place >= 0 {
			ses.withdraw(place)
		} else if q != nil {
			ses.endSearch(q, reasonClientDisconnect, nil)
		}
	}
	return ses.state, s, q != nil || place >= 0
}

// endReason returns the reason for which the session has begun to end, or "".
func (ses *session) endReason() string {
	ses.mu.Lock()
	defer ses.mu.Unlock()
	if ses.state == sessionOpen {
		return ""
	}
	return ses.reason
}

// dropped logs a packet that has no receiver.
func (ses *session) dropped(p parser.Packet) {
	ses.srv.log.DebugContext(ses.conn.LifetimeContext(), "socketio: packet dropped",
		"sid", ses.conn.ID(), "nsp", clip(ses.srv.recordedName(p.Namespace), loggedName), "type", p.Type.String())
}

// write is the only writer of messages on the connection. It ends a draining session once
// the queue is written.
func (ses *session) write() {
	for ses.out.wait() {
		if err := ses.writeQueued(); err != nil {
			// Engine.IO has recorded the reason, unless the transport refuses the message.
			// The client may then have a part of its group, so the session cannot go on.
			ses.fail(reasonTransportError, "", err)
			return
		}
	}
	ses.mu.Lock()
	state, reason := ses.state, ses.reason
	ses.mu.Unlock()
	if state == sessionDraining { // else the goroutine that closed the queue ends the session
		ses.end(reason)
	}
}

// writeQueued writes queued groups and returns their budget. On polling it writes the
// groups that are queued when the client polls, up to pollingBody, in the response to that
// poll. On websocket it writes one group.
func (ses *session) writeQueued() (err error) {
	var groups []group
	defer func() { ses.out.done(groups, err == nil) }()
	_, err = ses.conn.WriteBatch(func() []payload.Packet {
		groups = ses.out.take(pollingBody)
		return messages(groups)
	})
	if err != errors.ErrUnsupported { // the value itself: a failed write may wrap it
		return err
	}
	groups = ses.out.take(0)
	for _, m := range messages(groups) {
		if err := ses.writeMessage(m); err != nil {
			return err
		}
	}
	return nil
}

func (ses *session) writeMessage(m payload.Packet) error {
	w, err := ses.conn.NextWriter(m.Frame)
	if err != nil {
		return err
	}
	if _, err = w.Write(m.Data); err != nil {
		_ = w.Close() // returns the same error
		return err
	}
	return w.Close()
}

// clip returns s when it has at most n bytes, else its longest prefix of whole characters
// within n bytes.
func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}
