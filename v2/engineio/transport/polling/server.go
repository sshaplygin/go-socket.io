package polling

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/url"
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

type serverConn struct {
	*payload.Payload
	transport    *Transport
	log          *slog.Logger // of the server; logger.Log until internal.SetLogger
	maxPayload   int
	writeTimeout time.Duration // zero means no bound
	// writeDeadline is the UnixNano of the deadline of SetWriteDeadline; zero means none.
	writeDeadline atomic.Int64

	closed       atomic.Bool               // Close was called: the session or the server ended it
	peerClosed   atomic.Bool               // NextReader returned the CLOSE of the client
	reported     atomic.Bool               // a poll answered the failure that ended the payload with a 500
	body         atomic.Pointer[bodyBound] // for the next POST; nil before the first one and during one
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

	// A response is not limited: maxPayload bounds what the server accepts. The
	// Go client reads a response under its own Transport.MaxPayload.
	return &serverConn{
		Payload:      payload.New(maxPayload, 0),
		transport:    t,
		log:          logger.Log,
		maxPayload:   maxPayload,
		writeTimeout: internal.WriteTimeout(t.WriteTimeout),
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
	var n int64
	if !t.IsZero() {
		n = t.UnixNano()
	}
	c.writeDeadline.Store(n)
	return c.Payload.SetWriteDeadline(t)
}

// bodyDeadline returns the deadline of a response body written from now on: the earlier
// of WriteTimeout from now and the deadline of SetWriteDeadline; the zero time means none.
func (c *serverConn) bodyDeadline() time.Time {
	var d time.Time
	if c.writeTimeout > 0 {
		d = time.Now().Add(c.writeTimeout)
	}
	if n := c.writeDeadline.Load(); n != 0 && (d.IsZero() || n < d.UnixNano()) {
		d = time.Unix(0, n)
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
	// as on the Node server, which deletes a closed client.
	if (r.Method == http.MethodGet || r.Method == http.MethodPost) && c.Payload.Closed() {
		c.SetHeaders(w, r)
		c.onRejected(r, internal.RejectUnknownSID, nil)
		internal.WriteError(w, http.StatusBadRequest, internal.CodeUnknownSID)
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
			c.onRejected(r, internal.RejectContentType, err)
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		// An announced length over the limit is refused before a byte is read; an
		// unannounced or understated one is cut by the reader at the limit.
		if r.ContentLength > int64(c.maxPayload) {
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
		c.onRejected(r, internal.RejectBadMethod, nil)
		internal.WriteError(w, http.StatusBadRequest, internal.CodeBadRequest)
	}
}

// feedBody feeds the body of r to the payload. The read deadline of the session bounds the read, also
// when it moves meanwhile, and replaces that of http.Server.ReadTimeout. A ResponseWriter that does
// not support SetReadDeadline leaves the read unbounded.
func (c *serverConn) feedBody(w http.ResponseWriter, r *http.Request) error {
	b := c.body.Swap(nil) // nil at the first POST, and at one that overlaps another
	if b == nil {
		b = &bodyBound{conn: c}
		b.timer = time.AfterFunc(math.MaxInt64, b.expire)
	}
	if !c.Payload.ReadDeadline().IsZero() {
		b.failed(r.Context(), http.NewResponseController(w).SetReadDeadline(time.Time{}))
	}
	b.set(w, r)
	b.expire()
	defer func() {
		b.set(nil, nil)
		b.timer.Stop()
		c.body.Store(b)
	}()
	return c.Payload.FeedIn(r.Body)
}

// bodyBound fails the read of a body when the read deadline of the session has passed. Its timer looks
// at the deadline that the session has when it fires, so one that fires late, for a request that has
// ended, does no harm to the next one.
type bodyBound struct {
	conn  *serverConn
	timer *time.Timer // calls expire

	mu sync.Mutex
	w  http.ResponseWriter // nil while no body is read, and after its deadline has passed
	r  *http.Request
}

// set makes the request the one whose body is read. After set(nil, nil) the handler owns w alone.
func (b *bodyBound) set(w http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.w, b.r = w, r
}

// expire fails the read if its deadline has passed, and sets the timer to the deadline otherwise.
func (b *bodyBound) expire() { b.failed(b.check()) }

func (b *bodyBound) failed(ctx context.Context, err error) {
	if err != nil && !errors.Is(err, http.ErrNotSupported) {
		b.conn.log.DebugContext(ctx, "engineio: set body read deadline failed", "err", err)
	}
}

func (b *bodyBound) check() (context.Context, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	d := b.conn.Payload.ReadDeadline()
	if b.w == nil || d.IsZero() {
		return nil, nil
	}
	if left := time.Until(d); left > 0 {
		b.timer.Reset(left)
		return nil, nil
	}
	w, ctx := b.w, b.r.Context()
	b.w, b.r = nil, nil
	// A deadline in the past fails the read at once, as progressWriter fails a write.
	return ctx, http.NewResponseController(w).SetReadDeadline(time.Unix(1, 0))
}

// servePoll answers a poll with the packets of the session. A poll that waits when the
// session ends is answered with a last packet: NOOP when the client sent CLOSE, CLOSE
// otherwise; a client that has gone does not receive it. An overlapping poll and a cancelled
// poll end the session. opens is true for the request that opens the session: without the OPEN
// packet its answer is an error, whatever has ended the session.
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
		internal.WriteError(w, http.StatusBadRequest, internal.CodeBadRequest)

	case errors.Is(err, payload.ErrOverlap):
		_ = c.Payload.Fail("write", errPollOverlap)
		c.onRejected(r, internal.RejectFlush, err)
		internal.WriteError(w, http.StatusBadRequest, internal.CodeBadRequest)

	case c.Payload.Closed() && !c.writeExpired():
		last := packet.CLOSE
		if c.peerClosed.Load() {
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

// writeExpired reports whether the deadline of SetWriteDeadline has passed.
func (c *serverConn) writeExpired() bool {
	n := c.writeDeadline.Load()
	return n != 0 && n <= time.Now().UnixNano()
}

// flushReason is the reason of a poll whose write deadline has passed: another one when an
// earlier poll has reported it or the connection was closed.
func (c *serverConn) flushReason() string {
	if !c.closed.Load() && c.reported.CompareAndSwap(false, true) {
		return internal.RejectFlush
	}
	return internal.RejectFlushAgain
}

// postStatus maps an error of FeedIn to the status of the POST it answers.
func postStatus(err error) int {
	if errors.Is(err, payload.ErrTooLarge) {
		return http.StatusRequestEntityTooLarge
	}
	return http.StatusBadRequest
}
