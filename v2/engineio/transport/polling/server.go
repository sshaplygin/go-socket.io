package polling

import (
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

// errPollOverlap ends the session of a client that polls while another poll waits. The
// text is that of the Node server.
var errPollOverlap = errors.New("overlap from client")

// errPostOverlap ends the session of a client that sends a POST while the server still has
// another one, as on the Node server, whose text it is: the packets of the refused POST are lost,
// and among them can be the PONG that the session waits for.
var errPostOverlap = errors.New("data request overlap from client")

// errBodyTimeout ends the session of a client whose POST body is not complete within
// Transport.RequestBodyTimeout. The text is that of the Node server.
var errBodyTimeout = errors.New("http request timeout")

// defaultRequestBodyTimeout is the httpRequestBodyTimeout of the Node server.
const defaultRequestBodyTimeout = 30 * time.Second

type serverConn struct {
	*payload.Payload
	transport    *Transport
	log          *slog.Logger // of the server; logger.Log until internal.SetLogger
	maxPayload   int
	writeTimeout time.Duration // zero means no bound
	bodyTimeout  time.Duration // zero means no bound
	// writeDeadline is the deadline of SetWriteDeadline; nil means none. It keeps the monotonic reading,
	// so that a step of the system clock does not move it.
	writeDeadline atomic.Pointer[time.Time]

	closed       atomic.Bool               // Close was called: the session or the server ended it
	peerClosed   atomic.Bool               // NextReader returned the CLOSE of the client
	replaced     atomic.Bool               // an upgrade has moved the session to another connection
	reported     atomic.Bool               // a poll answered the failure that ended the payload with a 500
	body         atomic.Pointer[bodyBound] // for the next POST; nil before the first one and during each
	remoteHeader http.Header
	localAddr    Addr
	remoteAddr   Addr
	url          url.URL

	opens      atomic.Pointer[http.Request]                    // the request that opens the session, until it is served
	onRejected func(r *http.Request, reason string, err error) // of the server
	sink       internal.PacketSink                             // gets the packets written; nil without an observer
}

// SetPacketSink implements internal.PacketSource.
func (c *serverConn) SetPacketSink(sink internal.PacketSink) {
	c.sink = sink
	internal.SetPayloadSink(c.Payload, sink)
}

func newServerConn(t *Transport, r *http.Request) *serverConn {
	maxPayload := t.MaxPayload
	if maxPayload <= 0 {
		maxPayload = payload.DefaultMaxPayload
	}

	bodyTimeout := t.RequestBodyTimeout
	if bodyTimeout == 0 {
		bodyTimeout = defaultRequestBodyTimeout
	}

	// A response is not limited: maxPayload bounds what the server accepts. The
	// Go client reads a response under its own Transport.MaxPayload.
	return &serverConn{
		Payload:      payload.New(maxPayload, 0),
		transport:    t,
		log:          logger.Log,
		maxPayload:   maxPayload,
		writeTimeout: internal.WriteTimeout(t.WriteTimeout),
		bodyTimeout:  max(bodyTimeout, 0),
		remoteHeader: r.Header,
		localAddr:    Addr{r.Host},
		remoteAddr:   Addr{r.RemoteAddr},
		url:          *r.URL,
		onRejected:   func(*http.Request, string, error) {},
	}
}

// Close closes the payload and records that the connection was closed, which lowers the
// log level of a waiting poll that fails because its write deadline has passed.
func (c *serverConn) Close() error {
	c.closed.Store(true)
	return c.Payload.Close()
}

// SetReplaced tells the connection that an upgrade moves the session to another one. Close follows.
func (c *serverConn) SetReplaced() { c.replaced.Store(true) }

// NextReader returns the next packet and records a CLOSE of the client.
func (c *serverConn) NextReader() (frame.Type, packet.Type, io.ReadCloser, error) {
	ft, pt, r, err := c.Payload.NextReader()
	if err == nil && pt == packet.CLOSE {
		c.peerClosed.Store(true)
	}
	return ft, pt, r, err
}

func (c *serverConn) URL() url.URL {
	return c.url
}

func (c *serverConn) LocalAddr() net.Addr {
	return c.localAddr
}

func (c *serverConn) RemoteAddr() net.Addr {
	return c.remoteAddr
}

func (c *serverConn) RemoteHeader() http.Header {
	return c.remoteHeader
}

func (c *serverConn) SetHeaders(w http.ResponseWriter, r *http.Request) {
	if strings.Contains(r.UserAgent(), ";MSIE") || strings.Contains(r.UserAgent(), "Trident/") {
		w.Header().Set("X-XSS-Protection", "0")
	}

	if c.transport.DisableCORS {
		return
	}

	// just in case the default behaviour gets changed and it has to handle an origin check
	checkOrigin := c.transport.CheckOrigin
	if checkOrigin == nil {
		checkOrigin = Default.CheckOrigin
	}

	if checkOrigin != nil && checkOrigin(r) {
		origin := r.Header.Get("Origin")
		if origin == "" {
			w.Header().Set("Access-Control-Allow-Origin", "*")
		} else {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Access-Control-Allow-Credentials", "true")
		}
	}
}

// SetWriteDeadline bounds the wait of NextWriter for a poll and the hand-over of a packet
// to it, as on the payload, and the write of each response body, where the earlier of it
// and WriteTimeout applies.
func (c *serverConn) SetWriteDeadline(t time.Time) error {
	if t.IsZero() {
		c.writeDeadline.Store(nil)
	} else {
		c.writeDeadline.Store(&t)
	}
	return c.Payload.SetWriteDeadline(t)
}

// bodyDeadline returns the deadline of a response body written from now on: the earlier
// of WriteTimeout from now and the deadline of SetWriteDeadline; the zero time means none.
func (c *serverConn) bodyDeadline() time.Time {
	var d time.Time
	if c.writeTimeout > 0 {
		d = time.Now().Add(c.writeTimeout)
	}
	if t := c.writeDeadline.Load(); t != nil && (d.IsZero() || t.Before(d)) {
		d = *t
	}
	return d
}

// progressWriter writes a response body with its Content-Length, flushes it and records
// whether a write was attempted. When the deadline of c.bodyDeadline passes during the
// write and flush, or has passed before them, it sets a write deadline in the past
// through http.ResponseController, which fails them at once, so that a body whose bound
// has passed is never sent. A deadline in the past only brings the end of the write
// forward: a deadline net/http derived from http.Server.WriteTimeout still applies when
// it is earlier. A ResponseWriter that does not support SetWriteDeadline
// (http.ErrNotSupported) leaves the write unbounded.
type progressWriter struct {
	w     http.ResponseWriter
	c     *serverConn
	wrote bool
}

func (p *progressWriter) Write(b []byte) (int, error) {
	rc := http.NewResponseController(p.w)
	d := p.c.bodyDeadline()
	if left := time.Until(d); !d.IsZero() && left <= 0 {
		// The bound has already passed. The timer would race the write, which a
		// short body wins: fail the write before it starts.
		_ = rc.SetWriteDeadline(time.Unix(1, 0))
	} else if !d.IsZero() {
		var mu sync.Mutex
		done := false
		expire := time.AfterFunc(left, func() {
			mu.Lock()
			defer mu.Unlock()
			if !done { // the handler still owns the response
				_ = rc.SetWriteDeadline(time.Unix(1, 0))
			}
		})
		defer func() {
			mu.Lock()
			done = true
			mu.Unlock()
			expire.Stop()
		}()
	}
	if !p.wrote {
		p.w.Header().Set("Content-Length", strconv.Itoa(len(b)))
	}
	p.wrote = true
	n, err := p.w.Write(b)
	if err == nil {
		// Without the flush, net/http would write a short body after the handler,
		// outside the bound.
		if err = rc.Flush(); errors.Is(err, http.ErrNotSupported) {
			err = nil
		}
	}
	return n, err
}

func (c *serverConn) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if c.opens.CompareAndSwap(r, nil) {
		c.SetHeaders(w, r)
		c.servePoll(w, r, true)
		return
	}

	// The session has ended but is still registered: the answer is that of an unknown sid,
	// as on the Node server, which deletes a closed client. Or an upgrade has overtaken the request,
	// and closes the connection too: the answer is that of a session on another transport.
	if (r.Method == http.MethodGet || r.Method == http.MethodPost) && (c.Payload.Closed() || c.replaced.Load()) {
		reason, code := internal.RejectUnknownSID, internal.CodeUnknownSID
		if c.replaced.Load() { // it is set before the payload closes
			reason, code = internal.RejectBadUpgrade, internal.CodeBadRequest
		}
		c.refuseBody(w, r)
		c.SetHeaders(w, r)
		c.onRejected(r, reason, nil)
		internal.WriteError(w, http.StatusBadRequest, code)
		return
	}

	switch r.Method {
	case http.MethodOptions:
		c.SetHeaders(w, r)
		if !c.transport.DisableCORS {
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		}
		w.WriteHeader(200)

	case http.MethodGet:
		c.SetHeaders(w, r)
		c.servePoll(w, r, false)

	case http.MethodPost:
		c.SetHeaders(w, r)

		if err := checkPostType(r.Header.Get("Content-Type")); err != nil {
			c.log.DebugContext(r.Context(), "engineio: unsupported content type", "err", err)
			c.refuseBody(w, r)
			c.onRejected(r, internal.RejectContentType, err)
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		// An announced length over the limit is refused before a byte is read; an
		// unannounced or understated one is cut by the reader at the limit.
		if r.ContentLength > int64(c.maxPayload) {
			c.refuseBody(w, r)
			c.onRejected(r, internal.RejectTooLarge, payload.ErrTooLarge)
			http.Error(w, payload.ErrTooLarge.Error(), http.StatusRequestEntityTooLarge)
			return
		}

		err := c.feedBody(w, r)
		if err != nil {
			c.log.DebugContext(r.Context(), "engineio: post payload failed", "err", err)
			reason := internal.RejectPost
			if errors.Is(err, payload.ErrTooLarge) {
				reason = internal.RejectTooLarge
			}
			overlap := errors.Is(err, payload.ErrOverlap)
			if overlap {
				_ = c.Payload.Fail("read", errPostOverlap)
			}
			c.onRejected(r, reason, err)
			if overlap {
				internal.WriteError(w, http.StatusBadRequest, internal.CodeBadRequest)
				return
			}
			http.Error(w, err.Error(), postStatus(err))
			return
		}

		if _, err = (&progressWriter{w: w, c: c}).Write([]byte("ok")); err != nil {
			c.log.DebugContext(r.Context(), "engineio: post answer failed", "err", err)
		}

	default:
		c.refuseBody(w, r)
		c.onRejected(r, internal.RejectBadMethod, nil)
		internal.WriteError(w, http.StatusBadRequest, internal.CodeBadRequest)
	}
}

// feedBody feeds the body of r to the payload, under the bound of bodyBound. The error of a body that
// RequestBodyTimeout has ended is errBodyTimeout, whatever has become of the session meanwhile.
func (c *serverConn) feedBody(w http.ResponseWriter, r *http.Request) error {
	b := c.body.Swap(nil) // nil at the first POST, and at one that overlaps another
	if b == nil {
		b = &bodyBound{conn: c}
	}
	b.w, b.r = w, r
	defer func() {
		b.end()
		c.body.Store(b)
	}()
	err := c.Payload.FeedIn(b)
	if err != nil && errors.Is(b.failure(), errBodyTimeout) {
		return errBodyTimeout
	}
	return err
}

// readBound returns when the read of a body that began at the given time ends: at the read deadline of
// the session or, when that is earlier, which late reports, RequestBodyTimeout after its beginning. The
// zero time means no bound.
func (c *serverConn) readBound(began time.Time) (d time.Time, late bool) {
	d = c.Payload.ReadDeadline()
	if c.bodyTimeout > 0 {
		if end := began.Add(c.bodyTimeout); d.IsZero() || end.Before(d) {
			return end, true
		}
	}
	return d, false
}

// refuseBody bounds what net/http reads of the body of a request that is answered without it.
func (c *serverConn) refuseBody(w http.ResponseWriter, r *http.Request) {
	d, _ := c.readBound(time.Now())
	c.deadlineFailed(r, internal.BoundBody(w, r, time.Time{}, d))
}

func (c *serverConn) deadlineFailed(r *http.Request, err error) {
	if err != nil && !errors.Is(err, http.ErrNotSupported) {
		c.log.DebugContext(r.Context(), "engineio: set body read deadline failed", "err", err)
	}
}

// bodyBound is the body of a POST whose read ends at serverConn.readBound, also when the read deadline of
// the session moves meanwhile. The first Read takes the deadline of http.Server.ReadTimeout from the
// request, and a timer fails the read when the bound has passed. Without a bound, or with a
// ResponseWriter that does not support SetReadDeadline, that of ReadTimeout stays in force, and is
// the only one.
//
// Unless the body of the request is known to be complete, the request has a deadline again when the
// handler returns, because net/http reads on (internal.BoundBody). The end of Request.Body tells
// that only while it is the body of net/http: that of a middleware can end earlier.
//
// A connection uses one bodyBound, and its timer, for all its POSTs. The timer looks at the bound that
// the body has when it fires, so one that fires late, for a request that has ended, does no harm to
// the next one.
type bodyBound struct {
	conn *serverConn

	// Of the handler; expire uses w and r while reading is true.
	w       http.ResponseWriter
	r       *http.Request
	started bool      // Read has been called
	ended   bool      // Read has returned the end of Request.Body
	since   time.Time // when the read began and the deadline of ReadTimeout was replaced; else zero

	mu      sync.Mutex
	reading bool        // the timer bounds the read
	expired error       // why the timer has ended the read; nil unless it has
	timer   *time.Timer // calls expire; nil before the first read
}

// Read implements io.Reader. A read that the timer has ended fails with its reason, also when
// Request.Body reports something else, or its end: net/http reads the connection as soon as it has the
// whole body, and the deadline that the timer has set at the same moment would then have ended
// that read, and the context of the connection.
func (b *bodyBound) Read(p []byte) (int, error) {
	if !b.started {
		b.started = true
		b.start()
	}
	n, err := b.r.Body.Read(p)
	if err == nil {
		return n, nil
	}
	b.stop()
	if failure := b.failure(); failure != nil {
		return n, failure
	}
	b.ended = err == io.EOF
	return n, err
}

// failure returns why the timer has ended the read: errBodyTimeout, or os.ErrDeadlineExceeded for the
// read deadline of the session. nil means that it has not.
func (b *bodyBound) failure() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.expired
}

func (b *bodyBound) start() {
	since := time.Now()
	if d, _ := b.conn.readBound(since); d.IsZero() {
		return
	}
	err := http.NewResponseController(b.w).SetReadDeadline(time.Time{})
	b.conn.deadlineFailed(b.r, err)
	if errors.Is(err, http.ErrNotSupported) {
		return
	}
	b.since = since
	b.mu.Lock()
	b.reading = true
	b.mu.Unlock()
	b.expire()
}

// stop ends the bound of the timer. After it the handler owns w alone.
func (b *bodyBound) stop() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.reading {
		b.reading = false
		b.timer.Stop()
	}
}

// end leaves the request with a deadline, unless its body is known to be complete, and forgets it.
func (b *bodyBound) end() {
	b.stop()
	began := b.since
	if began.IsZero() {
		began = time.Now()
	}
	d, _ := b.conn.readBound(began)
	var err error
	switch {
	case b.failure() != nil:
		internal.CloseConnection(b.w, b.r) // the deadline of the timer has passed
	case !b.ended:
		err = internal.BoundBody(b.w, b.r, b.since, d)
	case !b.since.IsZero() && b.r.ProtoMajor < 2 && internal.ReplacedBody(b.r):
		// That of ReadTimeout does not come back: it can have passed during a read that has succeeded.
		err = internal.SetBodyDeadline(b.w, b.r, d)
	}
	b.conn.deadlineFailed(b.r, err)
	b.w, b.r, b.started, b.ended, b.since, b.expired = nil, nil, false, false, time.Time{}, nil
}

// expire fails the read if its bound has passed, and sets the timer to the bound otherwise.
func (b *bodyBound) expire() {
	if r, err := b.check(); err != nil {
		b.conn.deadlineFailed(r, err)
	}
}

func (b *bodyBound) check() (*http.Request, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.reading {
		return nil, nil
	}
	d, late := b.conn.readBound(b.since)
	left := time.Until(d)
	switch {
	case left <= 0:
		b.reading, b.expired = false, os.ErrDeadlineExceeded
		if late {
			b.expired = errBodyTimeout
		}
		// A deadline in the past fails the read at once, as progressWriter fails a write.
		return b.r, http.NewResponseController(b.w).SetReadDeadline(time.Unix(1, 0))
	case b.timer == nil:
		b.timer = time.AfterFunc(left, b.expire)
	default:
		b.timer.Reset(left)
	}
	return nil, nil
}

// servePoll answers a poll with the packets of the session. A poll that waits when the
// session ends is answered with a last packet: NOOP when the client sent CLOSE, CLOSE
// otherwise; a client that has gone does not receive it. A poll that an upgrade has overtaken gets
// NOOP too: the session goes on. An overlapping poll and a cancelled poll end the session. opens is
// true for the request that opens the session: without the OPEN packet its answer is an error,
// whatever has ended the session, and also when an upgrade has overtaken the request.
func (c *serverConn) servePoll(w http.ResponseWriter, r *http.Request, opens bool) {
	w.Header().Set("Content-Type", contentType)

	// FlushOutContext has returned, so the session writer no longer uses w. If it had
	// already started the response, a second one would corrupt it.
	pw := &progressWriter{w: w, c: c}
	var err error
	if opens {
		err = internal.FlushOpen(r.Context(), c.Payload, pw)
	} else {
		err = c.Payload.FlushOutContext(r.Context(), pw)
	}
	switch {
	case err == nil:

	case pw.wrote:
		c.log.DebugContext(r.Context(), "engineio: poll response failed after it was started", "err", err)

	case opens:
		// The server reports a session that has failed to open. One that is upgraded is open: another
		// poll has had its OPEN.
		if c.replaced.Load() || paused(err) {
			c.onRejected(r, internal.RejectBadUpgrade, nil)
		}
		internal.WriteError(w, http.StatusBadRequest, internal.CodeBadRequest)

	case errors.Is(err, payload.ErrOverlap):
		_ = c.Payload.Fail("write", errPollOverlap)
		c.onRejected(r, internal.RejectFlush, err)
		internal.WriteError(w, http.StatusBadRequest, internal.CodeBadRequest)

	case c.Payload.Closed() && !c.writeExpired():
		last := packet.CLOSE
		if c.peerClosed.Load() || c.replaced.Load() {
			last = packet.NOOP
		}
		if c.sink != nil {
			c.sink.Wrote(frame.String, last, nil, false)
			c.sink.Later()
		}
		if _, err := pw.Write([]byte{last.StringByte()}); err != nil {
			c.log.DebugContext(r.Context(), "engineio: last poll response failed", "err", err)
		}

	default:
		c.onRejected(r, c.flushReason(), err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

// paused reports whether err is that of a payload which UPGRADE has paused.
func paused(err error) bool {
	e, ok := err.(payload.Error)
	return ok && e.Temporary()
}

// writeExpired reports whether the deadline of SetWriteDeadline has passed.
func (c *serverConn) writeExpired() bool {
	t := c.writeDeadline.Load()
	return t != nil && !time.Now().Before(*t)
}

// flushReason is the reason of a poll whose write deadline has passed: another one when an
// earlier poll has reported it or the connection was closed.
func (c *serverConn) flushReason() string {
	if !c.closed.Load() && c.reported.CompareAndSwap(false, true) {
		return internal.RejectFlush
	}
	return internal.RejectFlushAgain
}

// postStatus maps an error of feedBody to the status of the POST it answers.
func postStatus(err error) int {
	switch {
	case errors.Is(err, payload.ErrTooLarge):
		return http.StatusRequestEntityTooLarge
	case errors.Is(err, errBodyTimeout):
		return http.StatusRequestTimeout
	}
	return http.StatusBadRequest
}
