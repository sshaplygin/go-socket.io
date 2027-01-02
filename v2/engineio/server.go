package engineio

import (
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio/internal"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
	"github.com/sshaplygin/go-socket.io/v2/engineio/session"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

var (
	_ http.Handler = (*Server)(nil)
	_ BatchWriter  = (*session.Session)(nil) // what Accept returns
	_ Lifecycle    = (*session.Session)(nil)
)

// protocolVersion is the only value of the EIO query parameter the server serves.
const protocolVersion = "4"

// Server is instance of server
type Server struct {
	pingInterval   time.Duration
	pingTimeout    time.Duration
	upgradeTimeout time.Duration
	maxPayload     int // advertised in the OPEN packet

	transports *transport.Manager
	sessions   *session.Manager

	requestChecker CheckerFunc
	connInitor     ConnInitorFunc

	connChan  chan *session.Session // hands sessions to Accept; never closed
	closed    chan struct{}         // closed by Close
	closeOnce sync.Once
	pending   pending // what the hooks and records of the handshakes and sessions still run for

	log          *slog.Logger
	hooks        *Hooks // of the application and LoggingHooks; every field is set
	sessionHooks *internal.SessionHooks
	onRejected   func(r *http.Request, reason string, err error) // for the polling connections
}

// NewServer returns a server. It keeps private copies of the *polling.Transport and
// *websocket.Transport values of opts.Transports, with the Options overrides applied, so
// later changes to those structs have no effect on the server.
func NewServer(opts *Options) *Server {
	transports := serverTransports(opts)
	s := &Server{
		transports:     transport.NewManager(transports),
		pingInterval:   opts.getPingInterval(),
		pingTimeout:    opts.getPingTimeout(),
		upgradeTimeout: opts.getUpgradeTimeout(),
		maxPayload:     advertisedMaxPayload(transports),
		requestChecker: opts.getRequestChecker(),
		connInitor:     opts.getConnInitor(),
		sessions:       session.NewManager(opts.getSessionIDGenerator()),
		connChan:       make(chan *session.Session, 1),
		closed:         make(chan struct{}),
		pending:        pending{settled: make(chan struct{})},
		log:            opts.getLogger(),
	}
	s.observe(opts)
	return s
}

// Close closes server. Accept returns io.EOF from then on, and a request that would open a
// session is answered 503 Service Unavailable. Every session not yet
// returned by Accept, and every session whose handshake has begun and completes later, is closed
// and removed; sessions already accepted stay open. Close can be called several times,
// also at the same time: a call that finds another one at work on the waiting session
// does not wait for it.
func (s *Server) Close() error {
	s.closeOnce.Do(func() {
		close(s.closed)
		s.pending.close()
	})
	s.dropUnaccepted() // logs, so not inside closeOnce: a handler can call Close
	return nil
}

// Accept accepts a connection.
func (s *Server) Accept() (Conn, error) {
	select {
	case c := <-s.connChan:
		if !isClosed(s.closed) {
			return c, nil
		}
		s.drop(c)
	case <-s.closed:
	}
	return nil, io.EOF
}

// dropUnaccepted removes and closes the session waiting in the hand-off buffer, if any.
func (s *Server) dropUnaccepted() {
	select {
	case c := <-s.connChan:
		s.drop(c)
	default:
	}
}

func (s *Server) drop(c *session.Session) {
	s.sessions.Remove(c.ID()) // first: Shutdown calls the log handler, which can block
	_ = internal.Shutdown(c)
}

func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func (s *Server) Addr() net.Addr {
	return nil
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	sid, reqTransport := query.Get("sid"), query.Get("transport")

	var hs *handshake // nil for a request of a session and for a preflight
	if sid == "" && r.Method != http.MethodOptions {
		var started handshake
		hs = &started
		// Before the hook, whose Close comes to a handshake that has begun. The request is in the
		// count of the server from here until it returns, whatever the application does in it.
		closed := !s.pending.enter()
		if !closed {
			defer s.pending.leave()
		}
		s.startHandshake(hs, r, reqTransport)
		defer func() { hs.end(hs.stage, errPanicked) }() // no effect unless something panics

		if closed {
			s.boundBody(w, r)
			http.Error(w, "server shutting down", http.StatusServiceUnavailable)
			s.refuse(hs, r, RejectServerClosed, nil)
			return
		}
	}

	if query.Get("EIO") != protocolVersion {
		s.writeError(w, r, http.StatusBadRequest, internal.CodeUnsupportedProto)
		s.refuse(hs, r, RejectBadEIO, nil)
		return
	}

	srvTransport, ok := s.transports.Get(reqTransport)
	if !ok {
		s.writeError(w, r, http.StatusBadRequest, internal.CodeUnknownTransport)
		s.refuse(hs, r, RejectBadTransport, nil)
		return
	}

	header, err := s.requestChecker(r)
	if err != nil {
		s.writeError(w, r, http.StatusForbidden, internal.CodeForbidden)
		s.refuse(hs, r, RejectChecker, err)
		return
	}

	for k, v := range header {
		w.Header()[k] = v
	}

	if sid == "" {
		s.serveNew(w, r, hs, srvTransport)
		return
	}
	reqSession, ok := s.sessions.Get(sid)
	if !ok {
		s.refuseUnknown(w, r)
		return
	}

	// A request of the session's transport is served by the connection of the session, except a
	// request of the transport named "websocket": it would be a second connection of the session.
	// An upgrade can move the session at any time, so the connection and its transport are those
	// of one moment.
	conn, current := internal.Serving(reqSession)
	if current == reqTransport && reqTransport != "websocket" {
		// Only polling bounds the body of a POST itself. The connection of an application can serve no
		// requests, or return before the end of the body.
		if r.Method == http.MethodPost {
			if _, polls := conn.(session.Pauser); !polls {
				internal.BoundPost(reqSession, w, r)
			}
		}
		if conn != nil {
			conn.ServeHTTP(w, r)
		}
		return
	}

	// Anything else is an upgrade. A closed session cannot make one: as the Node server,
	// which deletes a closed client, the server answers as for an unknown sid.
	if internal.Closed(reqSession) {
		s.refuseUnknown(w, r)
		return
	}

	// The upgrade is reserved before the transport accepts (hijacks) the request, so that a
	// session upgrades once; a request for a session already on reqTransport, or whose
	// upgrade is reserved or done, is rejected without the hijack.
	if current == reqTransport || !s.canUpgrade(current, reqTransport) ||
		!internal.ReserveUpgrade(reqSession, s.upgradeTimeout) {
		s.writeError(w, r, http.StatusBadRequest, internal.CodeBadRequest)
		s.refuse(nil, r, RejectBadUpgrade, nil)
		return
	}

	transportConn := s.acceptUpgrade(w, r, reqSession, srvTransport)
	if transportConn == nil {
		return
	}
	s.own(transportConn)
	reqSession.Upgrade(reqTransport, transportConn)

	if handler, ok := transportConn.(http.Handler); ok {
		handler.ServeHTTP(w, r)
	}
}

// serveNew serves a request without a sid: hs, which opens a session, or a preflight when hs is
// nil.
func (s *Server) serveNew(w http.ResponseWriter, r *http.Request, hs *handshake, t transport.Transport) {
	// A handshake is a GET. An OPTIONS preflight reaches the transport, which answers it
	// with the CORS headers, and opens no session.
	if hs != nil && r.Method != http.MethodGet {
		s.writeError(w, r, http.StatusBadRequest, internal.CodeBadHandshake)
		s.refuse(hs, r, RejectBadHandshakeMethod, nil)
		return
	}

	if hs != nil {
		hs.stage = HandshakeResultAccept
	}
	conn, err := t.Accept(w, r)
	if err != nil {
		s.acceptFailed(w, r, hs, err, "transport accept err: ")
		return
	}
	s.own(conn)
	if hs == nil {
		if handler, ok := conn.(http.Handler); ok {
			handler.ServeHTTP(w, r)
		}
		_ = conn.Close()
		return
	}

	hs.stage = HandshakeResultInit
	inited := make(chan bool, 1) // whether ConnInitor has returned
	newSession, err := s.newSession(hs, conn, t.Name(), inited)
	if err != nil {
		s.writeError(w, r, http.StatusBadRequest, internal.CodeBadRequest)
		s.refuse(hs, r, RejectInit, err)
		return
	}

	returned := false
	defer func() {
		if !returned { // a panic of the application, which net/http can recover
			internal.Abort(newSession, errPanicked)
			s.forget(newSession.ID()) // unless it has been open, initFailed does this too
			select {
			case inited <- false:
			default: // ServeHTTP has panicked
			}
		}
	}()
	internal.SetHandshake(conn, r)
	s.connInitor(r, newSession)
	inited <- true
	// Not the connection of the session: once that has its ID, an upgrade can move it.
	if handler, ok := conn.(http.Handler); ok {
		handler.ServeHTTP(w, r)
	}
	returned = true
	internal.RequestEnded(newSession)
}

// forget removes the session with sid if it is closed. Another one can have this ID.
func (s *Server) forget(sid string) {
	if ses, ok := s.sessions.Get(sid); ok && internal.Closed(ses) {
		s.sessions.Remove(sid)
	}
}

// own gives a connection that a transport has accepted the logger and the hooks of the server.
func (s *Server) own(conn transport.Conn) {
	internal.SetLogger(conn, s.log)
	internal.SetRejected(conn, s.onRejected)
}

// refuseUnknown answers a request for a session that does not exist, or no longer.
func (s *Server) refuseUnknown(w http.ResponseWriter, r *http.Request) {
	s.writeError(w, r, http.StatusBadRequest, internal.CodeUnknownSID)
	s.refuse(nil, r, RejectUnknownSID, nil)
}

// writeError answers a request that no session gets.
func (s *Server) writeError(w http.ResponseWriter, r *http.Request, status, code int) {
	s.boundBody(w, r)
	internal.WriteError(w, status, code)
}

// boundBody bounds what net/http reads of the body of a request that no session gets: as a session
// that opens now would, unless http.Server.ReadTimeout does it.
func (s *Server) boundBody(w http.ResponseWriter, r *http.Request) {
	if internal.ReadTimeout(r) > 0 {
		return
	}
	// It fails only on a connection that has ended.
	_ = internal.BoundBody(w, r, time.Time{}, time.Now().Add(s.pingInterval+s.pingTimeout))
}

// Count counts connected
func (s *Server) Count() int {
	return s.sessions.Count()
}

// Remove session from sessions pool. Experimental API.
func (s *Server) Remove(sid string) {
	s.sessions.Remove(sid)
}

// newSession creates the session of hs, which ends the handshake unless newSession fails. Accept gets
// the session once it is open and inited has true; false means that the caller has closed it.
func (s *Server) newSession(hs *handshake, conn transport.Conn, reqTransport string, inited <-chan bool) (*session.Session, error) {
	params := transport.ConnParameters{
		PingInterval: s.pingInterval,
		PingTimeout:  s.pingTimeout,
		Upgrades:     s.transports.UpgradeFrom(reqTransport),
		MaxPayload:   s.maxPayload,
	}

	sid := s.sessions.NewID()
	hs.info.SID = sid
	newSession, err := session.New(conn, sid, reqTransport, params, s.log)
	if err != nil {
		return nil, err
	}
	hs.ended = true
	internal.Observe(newSession, s.sessionHooks, hs.Handshake)

	// Register before the handshake: the client may send its next request
	// with this sid as soon as it reads the OPEN packet.
	s.sessions.Add(newSession)

	// The request is in the count, so the session can enter it. Its opening, which the goroutine
	// below runs to its end, or the report of its close takes it out (SessionHooks.Settled).
	s.pending.add()
	h := hs.Handshake
	go func(newSession *session.Session) {
		returned := false
		defer func() {
			if !returned { // a hook of the application has ended this goroutine, and Open the session
				s.forget(newSession.ID())
			}
		}()
		err := internal.Open(newSession, h)
		returned = true
		if err != nil {
			return // initFailed has removed it
		}
		select {
		case ok := <-inited:
			if !ok {
				return
			}
		case <-s.closed:
			s.drop(newSession)
			return
		}

		select {
		case s.connChan <- newSession:
			if isClosed(s.closed) { // Close may have emptied the buffer before this send
				s.dropUnaccepted()
			}
		case <-s.closed:
			s.drop(newSession)
		}
	}(newSession)

	return newSession, nil
}

// serverTransports returns the transports of opts, with a private copy of each
// *polling.Transport and *websocket.Transport that carries the positive Options overrides
// and, on polling, DisableCORS when Options sets it.
// polling.Default.CheckOrigin, the fallback of a polling transport without CheckOrigin,
// is resolved into the copy. Other transports are used as given.
func serverTransports(opts *Options) []transport.Transport {
	var maxPayload int
	var writeTimeout, bodyTimeout time.Duration
	var disableCORS bool
	if opts != nil {
		maxPayload, writeTimeout = max(opts.MaxPayload, 0), max(opts.WriteTimeout, 0)
		bodyTimeout = max(opts.RequestBodyTimeout, 0)
		disableCORS = opts.DisableCORS
	}
	trs := opts.getTransport()
	out := make([]transport.Transport, len(trs))
	for i, t := range trs {
		switch t := t.(type) {
		case *polling.Transport:
			c := *t
			if c.CheckOrigin == nil {
				c.CheckOrigin = polling.Default.CheckOrigin
			}
			if c.CheckOrigin == nil {
				c.CheckOrigin = func(*http.Request) bool { return false } // no CORS headers
			}
			c.MaxPayload, c.WriteTimeout = override(c.MaxPayload, maxPayload), override(c.WriteTimeout, writeTimeout)
			c.RequestBodyTimeout = override(c.RequestBodyTimeout, bodyTimeout)
			c.DisableCORS = c.DisableCORS || disableCORS
			out[i] = &c
		case *websocket.Transport:
			c := *t
			c.MaxPayload, c.WriteTimeout = override(c.MaxPayload, maxPayload), override(c.WriteTimeout, writeTimeout)
			out[i] = &c
		default:
			out[i] = t
		}
	}
	return out
}

// override returns option when it is positive, and value otherwise.
func override[T int | time.Duration](value, option T) T {
	if option > 0 {
		return option
	}
	return value
}

// advertisedMaxPayload is the maxPayload of the OPEN packet: the POST limit of the
// polling transport, which a client uses to batch its POSTs. Without a polling
// transport it is the message limit of the websocket transport, as the single
// maxHttpBufferSize of the Node server bounds both; payload.DefaultMaxPayload when
// neither is configured. The defaults are those the transports apply.
func advertisedMaxPayload(transports []transport.Transport) int {
	limit := 0
	for _, t := range transports {
		switch t := t.(type) {
		case *polling.Transport:
			return orDefault(t.MaxPayload)
		case *websocket.Transport:
			if limit == 0 {
				limit = orDefault(t.MaxPayload)
			}
		}
	}
	return orDefault(limit)
}

func orDefault(limit int) int {
	if limit <= 0 {
		return payload.DefaultMaxPayload
	}
	return limit
}

// acceptFailed answers a request whose transport refused to accept it. A
// websocket.HandshakeError has already been answered by the transport; a response
// writer that cannot be hijacked is answered 501, logged with reason "no hijacker";
// anything else is a 502 whose body starts with prefix. hs is nil for an upgrade.
func (s *Server) acceptFailed(w http.ResponseWriter, r *http.Request, hs *handshake, err error, prefix string) {
	s.boundBody(w, r) // net/http reads the rest of the body after the short answer of the transport, too
	var handshake websocket.HandshakeError
	switch {
	case errors.As(err, &handshake):
		s.refuse(hs, r, RejectAccept, err)
	case errors.Is(err, websocket.ErrNotHijacker):
		http.Error(w, "websocket upgrade is not supported by this connection", http.StatusNotImplemented)
		s.refuse(hs, r, RejectNoHijacker, err)
	default:
		http.Error(w, prefix+err.Error(), http.StatusBadGateway)
		s.refuse(hs, r, RejectAccept, err)
	}
}

// canUpgrade reports whether a session on transport from may move to
// transport to, that is whether to comes later in the configured transport
// order. Anything else, including a request on an earlier transport with a
// live sid, is rejected by ServeHTTP instead of being treated as an upgrade.
func (s *Server) canUpgrade(from, to string) bool {
	for _, name := range s.transports.UpgradeFrom(from) {
		if name == to {
			return true
		}
	}
	return false
}
