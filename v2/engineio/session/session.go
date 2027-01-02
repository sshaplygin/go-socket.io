package session

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

// Pauser is connection which can be paused and resumes.
type Pauser interface {
	Pause()
	Resume()
}

// upgrader is a connection that is told while an upgrade is replacing it, and that can fail
// in the meantime.
type upgrader interface {
	SetUpgrading(on bool)
	Closed() bool
}

// peerCloser is a connection, websocket, that knows that its peer has ended it.
type peerCloser interface {
	PeerClosed() bool
}

// replaceable is a connection, polling, that is told when an upgrade replaces it: a request that still
// reaches it gets another answer than before, and than after the end of the session. SetReplaced is
// called under the lock of the session, at the moment of the switch, so it must not block.
type replaceable interface{ SetReplaced() }

type Session struct {
	conn      transport.Conn
	params    transport.ConnParameters
	transport string
	baseLog   *slog.Logger                // logger with the sid attribute
	log       atomic.Pointer[slog.Logger] // baseLog plus the current transport

	context interface{}

	// Set by setHandshake before the session is shared, and never changed.
	lifetime  context.Context
	handshake HandshakeRequest

	// See observe.go. hooks and first are set by setHooks before the session is shared.
	hooks     *internal.SessionHooks
	first     sink                 // of the connection that opened the session
	in, out   atomic.Pointer[flow] // nil until something observes the packets
	up        *upgradeStep         // guarded by the step
	started   bool                 // the server, which reserves the upgrades, starts them before Upgrade
	inside    context.Context      // of the SessionOpen hook, once isOpen is set
	isOpen    atomic.Bool
	openTaken atomic.Bool // the connection has given open the writer of the OPEN packet

	upgradeLocker sync.RWMutex  // guards conn, transport, deadline, closed, opened, the step, upgrade and heartbeat fields
	closed        bool          // set by Close; a closed session is never upgraded
	opened        time.Time     // set by open; a session never opened logs no close
	lasted        time.Duration // set by Close: how long the session was open
	stepping      bool          // a step runs; its end reports a close that comes during it
	stepped       chan struct{} // closed at the end of the step; nil unless another one waits for it
	reported      bool          // the close has been reported
	settled       sync.Once     // see settle

	// The heartbeat of Engine.IO v4, started by open and stopped by Close. The
	// server sends PING when pingTimer fires and arms pongTimer, which closes the
	// session unless a PONG stops it first; a PONG restarts pingTimer. The first other packet
	// that the reader takes meanwhile, and the switch of an upgrade, start pongTimer again.
	pingTimer *time.Timer
	pongTimer *time.Timer // nil while no PING waits for its PONG
	// A packet may still start pongTimer again. Written under upgradeLocker; the reader loads it
	// without the lock for each packet.
	pongExtendable atomic.Bool
	pinging        bool      // a goroutine sends a PING: at most one does
	pingAgain      bool      // pingTimer has fired meanwhile
	pingAt         time.Time // when the PING went to the connection; zero until then and after its PONG

	candidate transport.Conn // the connection of a running upgrade; Close closes it, see pausing
	// Set when the upgrade answers the probe: from then on the client can be pausing polling,
	// so Close closes this channel instead of the candidate and leaves that to the upgrade.
	pausing chan struct{}

	// One goroutine answers the polls of all upgrades of the session with NOOP, because after a failed
	// one it can still wait for a poll. See sendNoops.
	noopStop  chan struct{} // closed at the end of the latest upgrade
	noopsSent bool          // the goroutine runs

	// The upgrade reservation, taken by internal.ReserveUpgrade before the connection of
	// an upgrade is accepted, so that at most one upgrade runs. It is returned when the
	// upgrade does not switch the session, and kept when it does.
	upgradeReserved bool
	upgradeTimeout  time.Duration // bounds the probe and UPGRADE of the reserved upgrade

	cause atomic.Pointer[closeCause] // the first close cause observed
	// The read deadline that setDeadline set on conn. It keeps the monotonic reading, as conn does, so that
	// a step of the system clock does not move it.
	deadline time.Time
}

// The reasons of the "engineio: session close" record.
const (
	reasonTransportClose = "transport close"
	reasonPingTimeout    = "ping timeout"
	reasonTransportError = "transport error"
	reasonForcedClose    = "forced close"
	reasonShutdown       = "server shutting down"
)

// errHeartbeatDirection is the error of a PING from the client: in Engine.IO v4 only
// the server sends PING. The text is that of the Node server.
var errHeartbeatDirection = errors.New("invalid heartbeat direction")

// errRequestEnded fails a handshake whose request ended before the OPEN packet was in its answer.
var errRequestEnded = errors.New("the request ended before the OPEN packet was sent")

type closeCause struct {
	reason string
	err    error // set for reasonTransportError only
}

func init() {
	internal.Shutdown = func(s io.Closer) error { return s.(*Session).close(reasonShutdown) }
	internal.ReserveUpgrade = func(s io.Closer, timeout time.Duration) bool {
		return s.(*Session).reserveUpgrade(timeout)
	}
	internal.ReleaseUpgrade = func(s io.Closer) { s.(*Session).releaseUpgrade() }
	internal.Closed = func(s io.Closer) bool { return s.(*Session).isClosed() }
	internal.Serving = func(s io.Closer) (http.Handler, string) {
		conn, transport := s.(*Session).current()
		h, _ := conn.(http.Handler)
		return h, transport
	}
	internal.BoundPost = func(s io.Closer, w http.ResponseWriter, r *http.Request) {
		// It fails only on a connection that has ended.
		_ = internal.BoundBody(w, r, time.Time{}, s.(*Session).readDeadline())
	}
}

// New creates a session over conn. log receives errors the session cannot
// return to a caller, with sid and transport attributes added; the transport
// attribute follows upgrades. nil means logger.Log.
func New(conn transport.Conn, sid, transport string, params transport.ConnParameters, log *slog.Logger) (*Session, error) {
	params.SID = sid
	baseLog := logger.Wrap(log).With("sid", sid)

	ses := &Session{
		transport: transport,
		conn:      conn,
		params:    params,
		baseLog:   baseLog,
		hooks:     noHooks,
	}
	ses.log.Store(baseLog.With("transport", transport))

	if err := ses.setDeadline(); err != nil {
		if closeErr := ses.Close(); closeErr != nil {
			ses.logger().DebugContext(ses.LifetimeContext(), "engineio: session close failed", "err", closeErr)
		}

		return nil, err
	}

	return ses, nil
}

func (s *Session) SetContext(v interface{}) {
	s.context = v
}

func (s *Session) Context() interface{} {
	return s.context
}

func (s *Session) ID() string {
	return s.params.SID
}

func (s *Session) Transport() string {
	s.upgradeLocker.RLock()
	defer s.upgradeLocker.RUnlock()

	return s.transport
}

// Close closes the session. Its close record names the first cause observed, or
// "forced close".
func (s *Session) Close() error {
	return s.close(reasonForcedClose)
}

// close closes the session. The first call reports it, after it has closed the connection and
// without the lock, because a hook is application code: it can block, or call Close. During a
// step the end of the step reports it. A concurrent close, such as one of the reader racing one
// of the ping timeout, can therefore return before the close is reported.
func (s *Session) close(reason string) error {
	s.observe(reason, nil)
	s.upgradeLocker.Lock()
	report := false
	if !s.closed && !s.opened.IsZero() {
		s.lasted = time.Since(s.opened)
		report = !s.stepping
		s.reported = report
	}
	conn, candidate := s.conn, s.candidate
	if s.pausing == nil {
		s.candidate = nil
	} else {
		candidate = nil // awaitUpgrade closes it
		if !s.closed {
			close(s.pausing)
		}
	}
	s.closed = true
	if s.pingTimer != nil {
		s.pingTimer.Stop()
	}
	s.stopPongTimer()
	s.upgradeLocker.Unlock()
	if report {
		// Also when the close of a connection, which can call a log handler, ends this goroutine
		// before the report.
		defer s.settle()
	}
	s.in.Load().end()
	s.out.Load().end()

	// An upgrade waiting for the probe ends with its connection, without switching.
	var candidateErr error
	if candidate != nil {
		candidateErr = candidate.Close()
	}
	err := conn.Close()
	if report {
		s.reportClose()
	}
	if candidateErr != nil {
		s.logger().DebugContext(s.LifetimeContext(), "engineio: close connection failed", "err", candidateErr)
	}
	return err
}

// observe records reason as the close cause unless one was observed before.
func (s *Session) observe(reason string, err error) {
	s.cause.CompareAndSwap(nil, &closeCause{reason, err})
}

// lost observes the end of the connection by err: "transport close" when its peer has ended
// it, "transport error" otherwise.
func (s *Session) lost(err error) {
	s.upgradeLocker.RLock()
	conn := s.conn
	s.upgradeLocker.RUnlock()
	if c, ok := conn.(peerCloser); ok && c.PeerClosed() {
		s.observe(reasonTransportClose, nil)
		return
	}
	s.observe(reasonTransportError, err)
}

// fail observes a non-nil err of a transport read as "ping timeout" once the read
// deadline of setDeadline has passed, as lost does before, and returns it.
func (s *Session) fail(err error) error {
	if err != nil {
		s.failed(err)
	}
	return err
}

// failed is the part of fail that a message does not need: without it fail, which runs for each message,
// is small enough for the compiler to inline.
func (s *Session) failed(err error) {
	if !time.Now().Before(s.readDeadline()) {
		s.observe(reasonPingTimeout, nil)
	} else {
		s.lost(err)
	}
}

// readDeadline returns the deadline of setDeadline.
func (s *Session) readDeadline() time.Time {
	s.upgradeLocker.RLock()
	defer s.upgradeLocker.RUnlock()
	return s.deadline
}

// failWrite observes a non-nil err of a transport write as lost does, which makes an expired
// WriteTimeout of the transport a "transport error", and returns it. The error of a message
// that the transport rejects is not observed, because the session goes on.
func (s *Session) failWrite(err error) error {
	if err != nil && !s.rejected(err) {
		s.lost(err)
	}
	return err
}

// rejected reports whether err is that of a message that the connection cannot carry. On polling
// it can also be the failure that closed the connection, such as a malformed POST.
func (s *Session) rejected(err error) bool {
	if !errors.Is(err, payload.ErrInvalidPayload) && !errors.Is(err, payload.ErrTooLarge) &&
		!errors.Is(err, websocket.ErrInvalidPacket) && !errors.Is(err, websocket.ErrTooLarge) &&
		!errors.Is(err, transport.ErrInvalidFrame) {
		return false
	}
	s.upgradeLocker.RLock()
	conn := s.conn
	s.upgradeLocker.RUnlock()
	c, ok := conn.(upgrader)
	return !ok || !c.Closed()
}

// frameReader and frameWriter observe the failures of a frame; io.EOF ends a frame.
type frameReader struct {
	io.ReadCloser
	s *Session
}

func (r frameReader) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	if err == io.EOF {
		return n, err
	}
	return n, r.s.fail(err)
}

func (r frameReader) Close() error { return r.s.fail(r.ReadCloser.Close()) }

type frameWriter struct {
	io.WriteCloser
	s *Session
}

func (w frameWriter) Write(p []byte) (int, error) {
	n, err := w.WriteCloser.Write(p)
	return n, w.s.failWrite(err)
}

func (w frameWriter) Close() error {
	err := w.s.failWrite(w.WriteCloser.Close())
	w.s.out.Load().deliver(true)
	return err
}

// NextReader returns the next MESSAGE of the session. When finished reading, the
// caller MUST Close the ReadCloser to unlock the connection's FrameReader.
//
// NextReader is the session's only reader: it consumes the PONGs that answer the
// heartbeat's PINGs, and the CLOSE and client PING packets that end the session. The
// PINGs and the ping timeout run on timers, so a caller that stops calling NextReader,
// or holds a reader open, until the ping timeout ends the session with reason "ping
// timeout" (engineio.Conn.NextReader states the caller's contract). While a PONG is due,
// the first other packet that NextReader takes starts the ping timeout again.
func (s *Session) NextReader() (frame.Type, io.ReadCloser, error) {
	for {
		ft, pt, r, err := s.nextReader()
		if err != nil {
			_ = s.fail(err)
			if closeErr := s.Close(); closeErr != nil {
				s.logger().DebugContext(s.LifetimeContext(), "engineio: session close failed", "err", closeErr)
			}

			return 0, nil, err
		}

		switch pt {
		case packet.PONG:
			// unlocks the wrapped connection's FrameReader
			err = s.fail(r.Close())
			if err == nil {
				rtt, answers := s.onPong()
				if !answers {
					continue
				}
				err = s.fail(s.setDeadline())
				s.hooks.PongReceived(s.LifetimeContext(), s.info(), rtt)
			}
			if err != nil {
				if closeErr := s.Close(); closeErr != nil {
					s.logger().DebugContext(s.LifetimeContext(), "engineio: session close failed", "err", closeErr)
				}

				return 0, nil, err
			}

		case packet.PING:
			// Only the server sends PING in Engine.IO v4; the session ends as the
			// Node server ends it.
			if err = r.Close(); err != nil {
				s.logger().DebugContext(s.LifetimeContext(), "engineio: close reader failed", "err", err)
			}

			s.observe(reasonTransportError, errHeartbeatDirection)
			if err = s.Close(); err != nil {
				s.logger().DebugContext(s.LifetimeContext(), "engineio: session close failed", "err", err)
			}

			return 0, nil, errHeartbeatDirection

		case packet.CLOSE:
			s.observe(reasonTransportClose, nil)
			// unlocks the wrapped connection's FrameReader
			if err = r.Close(); err != nil {
				s.logger().DebugContext(s.LifetimeContext(), "engineio: close reader failed", "err", err)
			}

			if err = s.Close(); err != nil {
				s.logger().DebugContext(s.LifetimeContext(), "engineio: session close failed", "err", err)
			}

			return 0, nil, io.EOF

		case packet.MESSAGE:
			// Caller must Close the ReadCloser to unlock the connection's
			// FrameReader when finished reading.
			return ft, frameReader{r, s}, nil

		default:
			// Unknown packet type. Close reader and try again.
			if err = s.fail(r.Close()); err != nil {
				s.logger().DebugContext(s.LifetimeContext(), "engineio: close reader failed", "err", err)
			}
		}
	}
}

func (s *Session) URL() url.URL {
	s.upgradeLocker.RLock()
	defer s.upgradeLocker.RUnlock()

	return s.conn.URL()
}

func (s *Session) LocalAddr() net.Addr {
	s.upgradeLocker.RLock()
	defer s.upgradeLocker.RUnlock()

	return s.conn.LocalAddr()
}

func (s *Session) RemoteAddr() net.Addr {
	s.upgradeLocker.RLock()
	defer s.upgradeLocker.RUnlock()

	return s.conn.RemoteAddr()
}

func (s *Session) RemoteHeader() http.Header {
	s.upgradeLocker.RLock()
	defer s.upgradeLocker.RUnlock()

	return s.conn.RemoteHeader()
}

// NextWriter attempts to obtain a WriteCloser from the session's connection.
// When finished writing, the caller MUST Close the WriteCloser to unlock the
// connection's FrameWriter.
func (s *Session) NextWriter(typ frame.Type) (io.WriteCloser, error) {
	w, err := s.nextWriter(typ, packet.MESSAGE)
	if s.failWrite(err) != nil {
		return nil, err
	}
	return frameWriter{w, s}, nil
}

// batchWriter is a connection that writes several packets as one body, as polling does.
type batchWriter interface {
	WriteBatch(take func() []payload.Packet) (int, error)
}

// WriteBatch implements engineio.BatchWriter.
func (s *Session) WriteBatch(take func() []payload.Packet) (n int, err error) {
	var rest []payload.Packet // taken and not written
	var invalid error         // that of the first packet that is no MESSAGE; rest ends before it
	taken := false
	defer func() { s.out.Load().deliver(true) }()
	for {
		conn, name := s.current()
		b, ok := conn.(batchWriter)
		if !ok && !taken {
			return n, errors.ErrUnsupported
		}
		if !ok { // an upgrade came between: conn writes the rest one after another
			written, err := s.writeEach(rest)
			if err == nil {
				err = invalid
			}
			return n + written, err
		}
		f := s.observed(true)
		written, err := b.WriteBatch(func() []payload.Packet {
			if !taken {
				rest, invalid = messagesOf(take())
				taken = true
			}
			return rest
		})
		if _, ok := conn.(internal.PacketSource); !ok && f != nil {
			for _, p := range rest[:written] {
				f.add(name, p.Frame, p.Type, p.Data, true, true)
			}
		}
		n, rest = n+written, rest[written:]
		if err == nil {
			return n, invalid
		}
		// See nextWriter: conn is paused, or was replaced after the pause.
		if op, ok := err.(payload.Error); ok && op.Temporary() || s.replaced(conn) {
			continue
		}
		return n, s.failWrite(err)
	}
}

// messagesOf returns the packets before the first one that is no MESSAGE, and the error of that
// one: another type would act on the session of the client.
func messagesOf(packets []payload.Packet) ([]payload.Packet, error) {
	for i, p := range packets {
		if p.Type != packet.MESSAGE {
			return packets[:i], fmt.Errorf("%w: packet of type %d in a batch", payload.ErrInvalidPayload, p.Type)
		}
	}
	return packets, nil
}

// writeEach writes packets one after another and returns how many it wrote.
func (s *Session) writeEach(packets []payload.Packet) (int, error) {
	for i, p := range packets {
		w, err := s.nextWriter(p.Frame, p.Type)
		if err == nil {
			_, err = w.Write(p.Data)
			if closeErr := w.Close(); err == nil {
				err = closeErr
			}
		}
		if err != nil {
			return i, s.failWrite(err)
		}
	}
	return len(packets), nil
}

// Upgrade moves the session to conn, a connection of the named transport, once the
// client has sent the probe and UPGRADE on it within the upgrade window: the timeout
// engineio.Server reserved the upgrade with, 10 s otherwise. The window starts now, so
// conn must have just been accepted. Only one upgrade of a session may run at a time:
// engineio.Server ensures it with the reservation; another caller must not start one
// before the previous upgrade has ended.
func (s *Session) Upgrade(transport string, conn transport.Conn) {
	setSink(conn, &sink{s, transport}) // before another goroutine can use conn
	go s.upgrading(transport, conn)
}

// InitSession sends the OPEN packet and starts the heartbeat. When it fails, the session is
// closed.
func (s *Session) InitSession() error { return s.open(internal.Handshake{}) }

// open is InitSession for the handshake hs, which it ends.
func (s *Session) open(hs internal.Handshake) error {
	ended, opened := false, false
	endStep := func() { ended = true; s.endStep() }
	defer func() {
		if !ended { // a hook has panicked or ended this goroutine, so SessionOpen has no SessionClose
			_ = s.Close()
			s.upgradeLocker.Lock()
			s.reported = true
			s.upgradeLocker.Unlock()
			s.endStep()
		}
		if !ended || !opened { // else the report of the close settles it
			s.settle()
		}
	}()

	closeWriter, err := s.writeOpen()
	if err != nil {
		s.lost(err) // also an error that failWrite takes for that of a message
		closeErr := s.Close()
		s.out.Load().deliver(false)
		c := s.cause.Load()
		if c.err != nil { // of abort, before that of the closed connection
			err = c.err
		}
		s.hooks.InitFailed(hs, s.info(), c.reason, err)
		endStep()
		// The handler of a record can block: the server has removed the session by now.
		if closeWriter != nil {
			s.logger().DebugContext(s.LifetimeContext(), "engineio: close writer failed", "err", closeWriter)
		}
		if closeErr != nil {
			s.logger().DebugContext(s.LifetimeContext(), "engineio: session close failed", "err", closeErr)
		}
		return err
	}
	s.out.Load().deliver(false)

	s.upgradeLocker.Lock()
	closed := s.closed
	if !closed {
		s.opened, s.stepping = time.Now(), true
		s.pingTimer = time.AfterFunc(s.params.PingInterval, s.ping)
	}
	s.upgradeLocker.Unlock()

	if !closed {
		_ = s.setDeadline() // again, because the write of OPEN can take long
	}

	if c := s.cause.Load(); closed && c.err != nil {
		// An abort, such as the panic of a ConnInitor, that came when OPEN was written.
		s.hooks.InitFailed(hs, s.info(), c.reason, c.err)
	} else if closed {
		s.hooks.HandshakeEnd(hs, s.info(), internal.HandshakeClosed, internal.ErrClosed)
	} else {
		opened = true
		s.hooks.HandshakeEnd(hs, s.info(), internal.HandshakeOK, nil)
		s.inside = s.hooks.SessionOpen(s.LifetimeContext(), s.info())
		s.isOpen.Store(true)
	}
	endStep()
	return nil
}

// abort ends the session because of err, which is not one of its connection.
func (s *Session) abort(err error) {
	s.observe(reasonTransportError, err)
	if closeErr := s.Close(); closeErr != nil {
		s.logger().DebugContext(s.LifetimeContext(), "engineio: session close failed", "err", closeErr)
	}
}

// requestEnded aborts a session that can no longer open: the client learns the session ID from the
// OPEN packet, and on a connection that is served by requests the first one has ended without it.
// Once open has the writer of OPEN, the request does not end before the packet is written or
// the connection has failed.
func (s *Session) requestEnded() {
	conn, _ := s.current()
	if _, ok := conn.(Pauser); ok && !s.openTaken.Load() {
		s.abort(errRequestEnded)
	}
}

// writeOpen writes the OPEN packet. After a failure, closeWriter is that of the writer's Close.
func (s *Session) writeOpen() (closeWriter, err error) {
	w, err := s.nextWriter(frame.String, packet.OPEN)
	if err != nil {
		return nil, err
	}
	s.openTaken.Store(true)
	// On polling the ConnInitor of the server has run since New set the deadline. The client can send
	// a POST as soon as it has OPEN, so the new one comes before it.
	_ = s.setDeadline()
	if _, err := s.params.WriteTo(w); err != nil {
		return w.Close(), err
	}
	return nil, w.Close()
}

// ping sends a PING and arms the timer that closes the session unless a PONG
// answers within PingTimeout, which extendPong and an upgrade can start again. It runs when pingTimer fires. The timer is armed
// before the write, so a write that blocks, as on a polling session whose client
// stopped polling, ends with the session. The read deadline is moved before
// the write too: measured from the previous PONG alone, it would expire before this
// PING's timeout whenever pingTimer fired late, and cut off a PONG that is in time.
//
// One goroutine sends the PINGs: when the timer fires while a write or a hook still holds
// ping, the next PING follows it at once.
func (s *Session) ping() {
	s.upgradeLocker.Lock()
	if s.closed || s.pinging {
		s.pingAgain = s.pinging
		s.upgradeLocker.Unlock()
		return
	}
	s.pinging, s.pingAt = true, time.Time{}
	s.stopPongTimer()
	var t *time.Timer
	t = time.AfterFunc(s.params.PingTimeout, func() {
		s.upgradeLocker.RLock()
		missed := s.pongTimer == t // not stopped by a PONG or Close in the meantime
		s.upgradeLocker.RUnlock()
		if missed {
			if err := s.close(reasonPingTimeout); err != nil {
				s.logger().DebugContext(s.LifetimeContext(), "engineio: session close failed", "err", err)
			}
		}
	})
	s.pongTimer = t
	s.pongExtendable.Store(true)
	s.upgradeLocker.Unlock()

	err := s.setDeadline()
	var w io.WriteCloser
	if err == nil {
		w, err = s.nextWriter(frame.String, packet.PING)
	}
	if err == nil {
		// Before the write returns, because the PONG can arrive earlier.
		s.upgradeLocker.Lock()
		s.pingAt = time.Now()
		s.upgradeLocker.Unlock()
		err = w.Close()
	}
	// A failed PING ends the session; its close record carries the failure.
	if s.failWrite(err) != nil {
		if closeErr := s.Close(); closeErr != nil {
			s.logger().DebugContext(s.LifetimeContext(), "engineio: session close failed", "err", closeErr)
		}
	}
	s.out.Load().deliver(false)
	if err == nil {
		s.hooks.PingSent(s.LifetimeContext(), s.info())
	}

	s.upgradeLocker.Lock()
	s.pinging = false
	if s.pingAgain && !s.closed {
		s.pingTimer.Reset(0)
	}
	s.pingAgain = false
	s.upgradeLocker.Unlock()
}

// onPong stops the ping timeout and schedules the next PING PingInterval from now, as the Node
// server does. rtt is the time since the PING was written. A PONG that answers no written PING
// does nothing: otherwise a client that sends PONGs and never polls would keep its session.
func (s *Session) onPong() (rtt time.Duration, answers bool) {
	s.upgradeLocker.Lock()
	defer s.upgradeLocker.Unlock()
	if s.closed || s.pingAt.IsZero() {
		return 0, false
	}
	rtt = time.Since(s.pingAt)
	s.pingAt = time.Time{}
	s.stopPongTimer()
	s.pingTimer.Reset(s.params.PingInterval)
	return rtt, true
}

// extendPong starts the ping timeout again for a packet other than a PONG that the reader has
// taken while a PONG is due, as the Node server does: once for each PING, whether or not the PING
// has been written. A peer that sends packets and never a PONG therefore keeps its session for less
// than twice PingTimeout after a PING, and for less than three times if the session is upgraded
// in that time. A timeout that has passed is not started again.
func (s *Session) extendPong() {
	s.upgradeLocker.Lock()
	extended := s.pongExtendable.Load() && s.restartPongTimer()
	s.pongExtendable.Store(false)
	s.upgradeLocker.Unlock()
	if extended {
		// It fails only on a connection that has ended, which the next read reports.
		_ = s.setDeadline()
	}
}

// restartPongTimer starts the ping timeout again, unless none runs or it has passed. The caller
// holds upgradeLocker.
func (s *Session) restartPongTimer() bool {
	if s.pongTimer == nil || !s.pongTimer.Stop() {
		return false
	}
	s.pongTimer.Reset(s.params.PingTimeout)
	return true
}

// stopPongTimer disarms the ping timeout. The caller holds upgradeLocker.
func (s *Session) stopPongTimer() {
	s.pongExtendable.Store(false)
	if s.pongTimer != nil {
		s.pongTimer.Stop()
		s.pongTimer = nil
	}
}

func (s *Session) nextReader() (frame.Type, packet.Type, io.ReadCloser, error) {
	for {
		s.upgradeLocker.RLock()
		conn, name, closed := s.conn, s.transport, s.closed
		s.upgradeLocker.RUnlock()
		if closed {
			// What a closed session has not read is dropped, the rest of a body too: its
			// connection may still have it.
			return 0, 0, nil, io.EOF
		}
		ft, pt, r, err := conn.NextReader()
		if err != nil {
			if op, ok := err.(payload.Error); ok && op.Temporary() {
				continue
			}
			if s.replaced(conn) {
				// An upgrade switched the session to a new connection and
				// closed this one while we waited on it; read from the new one.
				continue
			}
			return 0, 0, nil, err
		}
		// The packet has arrived in full. Before received, which can wait for a hook.
		if pt != packet.PONG && s.pongExtendable.Load() {
			s.extendPong()
		}
		return ft, pt, s.received(name, ft, pt, r, true), nil
	}
}

// current returns the connection of the session and the name of its transport.
func (s *Session) current() (transport.Conn, string) {
	s.upgradeLocker.RLock()
	defer s.upgradeLocker.RUnlock()
	return s.conn, s.transport
}

func (s *Session) nextWriter(ft frame.Type, pt packet.Type) (io.WriteCloser, error) {
	for {
		conn, name := s.current()
		w, err := s.writer(conn, name, ft, pt)
		if err != nil {
			if op, ok := err.(payload.Error); ok && op.Temporary() {
				continue
			}
			if s.replaced(conn) {
				// See nextReader: retry on the connection that replaced conn.
				continue
			}
			return nil, err
		}
		// Caller must Close the WriteCloser to unlock the connection's
		// FrameWriter when finished writing.
		return w, nil
	}
}

// setDeadline sets the read deadline of the connection to PingInterval plus
// PingTimeout from now. It runs when the session is created and when it opens, when a PING
// is sent, when the ping timeout starts again, after each PONG and after an upgrade, so the
// deadline expires no earlier than PingInterval after the ping timeout of the outstanding
// PING, however late pingTimer fired. The lock is that of a writer: of two calls at the same
// time the later deadline stays. The deadline is a backstop for reads the ping timeout
// cannot interrupt, such as the body read of a polling POST. Writes are bounded by the
// transport's WriteTimeout; the session sets no write deadline.
func (s *Session) setDeadline() error {
	s.upgradeLocker.Lock()
	defer s.upgradeLocker.Unlock()

	s.deadline = time.Now().Add(s.params.PingInterval + s.params.PingTimeout)

	return s.conn.SetReadDeadline(s.deadline)
}

// upgrading runs an upgrade between its hooks.
func (s *Session) upgrading(t string, conn transport.Conn) {
	if !s.started && !s.startUpgrade(t) {
		if err := conn.Close(); err != nil {
			s.logger().DebugContext(s.LifetimeContext(), "engineio: close connection failed", "err", err)
		}
		return
	}
	// Deferred: a log handler or a hook of a packet that ends this goroutine must not leave the
	// step open, after which the close of the session would never be reported. The timer of the
	// upgrade window then closes conn, unless the session has moved to it.
	err := error(&internal.FailedUpgrade{Result: internal.UpgradeError, Err: errUpgradeExited})
	defer func() { s.endUpgrade(err) }()
	err = s.upgrade(t, conn)
}

// upgrade moves the session to conn. Its error is an *internal.FailedUpgrade.
func (s *Session) upgrade(t string, conn transport.Conn) error {
	if !s.trackCandidate(conn) {
		return &internal.FailedUpgrade{Result: internal.UpgradeClosed, Err: errUpgradeClosed}
	}
	// The probe and UPGRADE must both arrive within the timeout of the accept of conn,
	// which happens right before Upgrade starts this goroutine. When it expires, expire
	// fails the upgrade as the deferred call does, as Node's upgradeTimeout does; closing
	// conn ends the read or write the upgrade waits on.
	s.upgradeLocker.RLock()
	timeout := s.upgradeTimeout
	s.upgradeLocker.RUnlock()
	if timeout <= 0 { // an upgrade started without the reservation
		timeout = internal.DefaultUpgradeTimeout
	}
	var expired atomic.Bool
	expire := time.AfterFunc(timeout, func() {
		expired.Store(true)
		s.untrackCandidate(conn)
	})
	err := s.probed(t, conn, expire)
	if err == errUpgradeLeft {
		return &internal.FailedUpgrade{Result: internal.UpgradeClosed, Err: errUpgradeClosed}
	}
	expire.Stop()
	s.untrackCandidate(conn) // on failure: return the reservation, then close conn
	switch {
	case err == nil:
		return nil
	case expired.Load():
		return &internal.FailedUpgrade{Result: internal.UpgradeTimeout, Err: errUpgradeExpired}
	case errors.Is(err, errUpgradeClosed) || s.isClosed():
		return &internal.FailedUpgrade{Result: internal.UpgradeClosed, Err: errUpgradeClosed}
	}
	return &internal.FailedUpgrade{Result: internal.UpgradeError, Err: err}
}

// probed answers the probe that arrives on conn, waits for UPGRADE and moves the session to
// conn, unless expire has fired. It logs what the hook of a failed upgrade does not get.
func (s *Session) probed(t string, conn transport.Conn, expire *time.Timer) error {
	debug := func(msg string, err error) { s.logger().DebugContext(s.up.ctx, msg, "err", err) }

	// Read a ping from the client.
	ft, pt, r, err := conn.NextReader()
	if err != nil {
		debug("engineio: upgrade probe failed", err)
		return err
	}
	r = s.received(t, ft, pt, r, false)

	if pt != packet.PING {
		if err := r.Close(); err != nil {
			debug("engineio: close reader failed", err)
		}
		return errUpgradePacket
	}
	// Wait to close the reader until after data is read and echoed in the reply.

	// The client may drop its poll once it has the answer to its probe.
	old, name := s.current()
	if u, ok := old.(upgrader); ok {
		u.SetUpgrading(true)
		defer u.SetUpgrading(false)
	}

	// Sent a pong in reply.
	closed := s.answerProbe(conn)
	if closed == nil {
		if err := r.Close(); err != nil {
			debug("engineio: close reader failed", err)
		}
		return errUpgradeClosed // or errUpgradeExpired, which upgrade tells
	}
	w, err := s.writer(conn, t, ft, packet.PONG)
	if err != nil {
		debug("engineio: upgrade probe failed", err)
		if closeErr := r.Close(); closeErr != nil {
			debug("engineio: close reader failed", closeErr)
		}
		return err
	}

	// echo
	if _, err = io.Copy(w, r); err != nil {
		debug("engineio: upgrade probe failed", err)
		if closeErr := w.Close(); closeErr != nil {
			debug("engineio: close writer failed", closeErr)
		}
		s.out.Load().deliver(false)
		if closeErr := r.Close(); closeErr != nil {
			debug("engineio: close reader failed", closeErr)
		}
		return err
	}

	if err = r.Close(); err != nil {
		debug("engineio: close reader failed", err)
		if closeErr := w.Close(); closeErr != nil {
			debug("engineio: close writer failed", closeErr)
		}
		s.out.Load().deliver(false)
		return err
	}

	err = w.Close()
	s.out.Load().deliver(false)
	if err != nil {
		debug("engineio: close writer failed", err)
		return err
	}

	// Only a connection that can be paused, polling, is upgraded from. It keeps
	// serving the session until UPGRADE; the NOOP completes its pending poll.
	p, ok := old.(Pauser)
	if !ok {
		return errUpgradeSource
	}

	stopNoops := make(chan struct{})
	defer close(stopNoops)
	s.startNoops(old, name, stopNoops)

	// Check for upgrade packet from the client.
	ft, pt, r, err = s.awaitUpgrade(conn, closed, expire)
	if err == errUpgradeLeft {
		return err
	}
	if err != nil {
		debug("engineio: upgrade probe failed", err)
		return err
	}
	r = s.received(t, ft, pt, r, false)

	err = r.Close()
	if err != nil {
		debug("engineio: close reader failed", err)
	}
	if pt != packet.UPGRADE {
		return errUpgradePacket
	}
	if err != nil {
		return err
	}

	// A handler of the application derives the logger. If it blocks, the window expires
	// and the session stays on the old connection, which must therefore still run.
	log := s.baseLog.With("transport", t)

	// Successful upgrade, unless the window has expired: Stop fails once expire has
	// fired. As the Node server does, pause the old connection only now: a poll still
	// waiting is answered with NOOP and the payload stops before the session moves to
	// conn.
	if !expire.Stop() {
		return errUpgradeExpired
	}
	p.Pause()
	if u, ok := old.(upgrader); ok && u.Closed() {
		return errUpgradeClosed // its reader delivers what it has received and ends the session
	}
	if !s.switchTransport(t, conn, log) {
		return errUpgradeClosed
	}

	if err := s.setDeadline(); err != nil { // the read deadline now applies to conn
		s.lost(err)
		_ = s.Close()
	}

	if closeErr := old.Close(); closeErr != nil {
		debug("engineio: close connection failed", closeErr)
	}
	return nil
}

// noopInterval is the least time between two NOOPs of an upgrade: the Node server
// checks for a pending poll every 100 ms.
const noopInterval = 100 * time.Millisecond

// startNoops makes the goroutine of sendNoops, and starts it unless it still runs for an upgrade
// that has failed, answer the polls of old until stop is closed.
func (s *Session) startNoops(old transport.Conn, name string, stop chan struct{}) {
	s.upgradeLocker.Lock()
	runs := s.noopsSent
	s.noopStop, s.noopsSent = stop, true
	s.upgradeLocker.Unlock()
	if !runs {
		go s.sendNoops(old, name)
	}
}

// noopsStopped ends the goroutine of sendNoops, unless another upgrade than that of stop runs.
func (s *Session) noopsStopped(stop chan struct{}) bool {
	s.upgradeLocker.Lock()
	defer s.upgradeLocker.Unlock()
	if s.noopStop == stop {
		s.noopsSent = false
	}
	return !s.noopsSent
}

// sendNoops answers the polls of old, the connection an upgrade replaces, with NOOP
// until the upgrade has ended: the client waits for its pending poll to end before it pauses
// polling and sends UPGRADE. Each NOOP waits for a poll, so a poll that arrives while
// one waits is answered at once, and the next NOOP follows at least noopInterval
// later, as on the Node server. After the upgrade a NOOP already waiting still answers the
// next poll, unless UPGRADE paused old or the session closed it, which fail it; that
// failure is expected.
func (s *Session) sendNoops(old transport.Conn, name string) {
	ended := false
	defer func() {
		if ended {
			return
		}
		// A hook or a log handler has ended this goroutine. The upgrade that runs now, if any, can
		// be a later one than that of the NOOP.
		s.upgradeLocker.Lock()
		defer s.upgradeLocker.Unlock()
		select {
		case <-s.noopStop:
			s.noopsSent = false
		default:
			time.AfterFunc(noopInterval, func() { s.sendNoops(old, name) })
		}
	}()
	for {
		w, err := s.writer(old, name, frame.String, packet.NOOP)
		if err == nil {
			err = w.Close()
		}
		s.out.Load().deliver(false)
		if err != nil {
			s.upgradeLocker.Lock()
			s.noopsSent = false
			s.upgradeLocker.Unlock()
			ended = true
			s.logger().DebugContext(s.LifetimeContext(), "engineio: upgrade noop failed", "err", err)
			return
		}
		pace := time.NewTimer(noopInterval)
		for paced := false; !paced; {
			s.upgradeLocker.RLock()
			stop := s.noopStop
			s.upgradeLocker.RUnlock()
			select {
			case <-stop:
				if s.noopsStopped(stop) {
					ended = true
					pace.Stop()
					return
				}
			case <-pace.C:
				paced = true
			}
		}
	}
}

// logger returns the session logger; its transport attribute follows upgrades.
func (s *Session) logger() *slog.Logger {
	return s.log.Load()
}

// switchTransport makes conn, on transport t, the session's connection and log,
// baseLog with t, its logger. The caller derives log before it pauses the old
// connection: that calls the handler. If the session has been closed, conn is
// closed instead and switchTransport reports false.
//
// A ping timeout that runs starts again, also after extendPong: engine.io-client holds its PONG
// back from the answer to the probe until it has sent UPGRADE. The Node server stops the timeout
// here and then waits for that PONG without a bound.
func (s *Session) switchTransport(t string, conn transport.Conn, log *slog.Logger) bool {
	s.upgradeLocker.Lock()
	if s.closed {
		s.upgradeLocker.Unlock()
		if err := conn.Close(); err != nil {
			s.logger().DebugContext(s.LifetimeContext(), "engineio: close connection failed", "err", err)
		}
		return false
	}
	if old, ok := s.conn.(replaceable); ok {
		old.SetReplaced()
	}
	s.conn = conn
	s.transport = t
	s.candidate, s.pausing = nil, nil
	s.restartPongTimer()
	s.log.Store(log)
	s.upgradeLocker.Unlock()
	return true
}

// trackCandidate records conn as the connection of the running upgrade, so that Close
// closes it. On a closed session it closes conn and reports false.
func (s *Session) trackCandidate(conn transport.Conn) bool {
	s.upgradeLocker.Lock()
	closed := s.closed
	if !closed {
		s.candidate = conn
	}
	s.upgradeLocker.Unlock()
	if closed {
		if err := conn.Close(); err != nil {
			s.logger().DebugContext(s.LifetimeContext(), "engineio: close connection failed", "err", err)
		}
	}
	return !closed
}

// answerProbe tells that the client of conn, the connection of the running upgrade, now gets the
// answer to its probe. The channel it returns is closed when the session closes; it is nil when
// the upgrade has ended.
func (s *Session) answerProbe(conn transport.Conn) <-chan struct{} {
	s.upgradeLocker.Lock()
	defer s.upgradeLocker.Unlock()
	if s.closed || s.candidate != conn {
		return nil
	}
	s.pausing = make(chan struct{})
	return s.pausing
}

// awaitUpgrade returns the next packet of conn, after the answer to the probe. When the session
// closes first, it returns errUpgradeLeft and conn stays open for the client until that packet or
// the end of the upgrade window, expire.
//
// The client pauses polling after the answer: it waits for the end of its poll, starts no other
// one and sends UPGRADE. If it reads the close of conn between, when the last poll has been
// answered before the session closed, engine.io-client gives the upgrade up and does not poll
// again, so it notices the close at its ping timeout only. If it reads the close after UPGRADE, or
// the answer to another poll, it notices at once. The Node server waits for UPGRADE too, unless a
// poll waits, which carries the close.
func (s *Session) awaitUpgrade(conn transport.Conn, closed <-chan struct{}, expire *time.Timer) (frame.Type, packet.Type, io.ReadCloser, error) {
	type result struct {
		ft  frame.Type
		pt  packet.Type
		r   io.ReadCloser
		err error
	}
	got := make(chan result)
	go func() {
		var res result
		res.ft, res.pt, res.r, res.err = conn.NextReader()
		select {
		case got <- res:
		case <-closed:
			expire.Stop()
			s.untrackCandidate(conn)
		}
	}()
	select {
	case res := <-got:
		return res.ft, res.pt, res.r, res.err
	case <-closed:
		return 0, 0, nil, errUpgradeLeft
	}
}

// untrackCandidate fails an upgrade that has not switched to conn: it returns the
// upgrade reservation and then closes conn, so a client that sees the close can upgrade
// again at once. It runs when the upgrade ends and when its window expires; only the
// first call finds conn as the candidate. After a switch the reservation is kept, and
// when the session was closed before the answer to the probe, Close has closed conn.
func (s *Session) untrackCandidate(conn transport.Conn) {
	s.upgradeLocker.Lock()
	failed := s.candidate == conn
	if failed {
		s.candidate, s.pausing = nil, nil
		s.upgradeReserved = false
	}
	s.upgradeLocker.Unlock()
	if failed {
		if err := conn.Close(); err != nil {
			s.logger().DebugContext(s.LifetimeContext(), "engineio: close connection failed", "err", err)
		}
	}
}

// reserveUpgrade takes the upgrade reservation for an upgrade bounded by timeout, unless
// the session is closed or an upgrade holds the reservation or has switched the session.
func (s *Session) reserveUpgrade(timeout time.Duration) bool {
	s.upgradeLocker.Lock()
	defer s.upgradeLocker.Unlock()
	if s.closed || s.upgradeReserved {
		return false
	}
	s.upgradeReserved, s.upgradeTimeout = true, timeout
	return true
}

// isClosed reports whether Close has run.
func (s *Session) isClosed() bool {
	s.upgradeLocker.RLock()
	defer s.upgradeLocker.RUnlock()
	return s.closed
}

// releaseUpgrade returns the upgrade reservation of an upgrade that never started.
func (s *Session) releaseUpgrade() {
	s.upgradeLocker.Lock()
	s.upgradeReserved = false
	s.upgradeLocker.Unlock()
}

// replaced reports whether conn is no longer the session's connection
// because an upgrade switched to another one. It is false once the session
// is closed, so a closed session's operations fail instead of moving on.
func (s *Session) replaced(conn transport.Conn) bool {
	s.upgradeLocker.RLock()
	defer s.upgradeLocker.RUnlock()
	return !s.closed && s.conn != conn
}
