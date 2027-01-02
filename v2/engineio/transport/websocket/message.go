package websocket

import (
	"bytes"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
)

// ErrMessageType is returned by a write of anything but a text or binary message.
var ErrMessageType = errors.New("websocket: only text and binary messages are supported")

// closeTimeout bounds how long a failing connection waits for a stuck writer and
// for the peer to accept the close frame it sends before the TCP close.
const closeTimeout = time.Second

// messageConn reads and writes complete WebSocket data messages. One reader and
// multiple writers may run concurrently. Data and control writes share one
// mutex. Incoming ping, pong and close frames are handled by wsutil, including
// between fragments. A protocol, limit or UTF-8 violation by the peer sends a
// close frame with the matching status (1002, 1009, 1007) and closes the
// connection; an I/O failure closes it without a frame. Argument errors of a
// local write leave the connection open.
type messageConn struct {
	raw      net.Conn
	reader   *wsutil.Reader
	state    ws.State
	maxBytes int
	// writeBuf is the wsutil.Writer buffer size; zero sizes it to hold the whole
	// message in one frame.
	writeBuf int

	readMu  sync.Mutex
	writeMu sync.Mutex

	cut bool // a write has failed, perhaps inside a frame; guarded by writeMu

	closeOnce sync.Once
	closeErr  error
	closed    atomic.Bool
	closing   atomic.Bool
	// draining is set while a close frame is being sent and, after a successful
	// half-close, until drainAndClose has closed the socket. Close only marks the
	// connection closed in that window; the socket close is left to closeWith, leave
	// and drainAndClose.
	draining atomic.Bool
	left     atomic.Bool // Close has ended the reads and writes with a deadline in the past
	// peerClosed is set when the peer has ended the connection: the reader got a valid close
	// frame, or found the connection lost, before this side closed it. It is set before the
	// reader closes the connection, so that a writer that fails because of that close finds
	// it set.
	peerClosed atomic.Bool

	total int64 // Data bytes declared across the current message's fragments.

	// writeTimeout bounds each data message write and each control frame answer; zero
	// means no bound. Under deadlineMu, userDeadline is the deadline set through
	// setWriteDeadline, armed the deadline of the write in progress and closeBy the
	// deadline of closeWith and leave; the zero time means none. The socket has the
	// earliest. deadlineMu also orders the read deadlines of the caller and of Close.
	writeTimeout time.Duration
	deadlineMu   sync.Mutex
	userDeadline time.Time
	armed        time.Time
	closeBy      time.Time
}

// newMessageConn wraps an upgraded connection. source supplies bytes already
// buffered by the handshake, or buffering chosen by the caller; nil reads
// directly from raw. clientSide selects the RFC 6455 masking rules. maxBytes is a
// positive data-message limit, excluding control frames. The caller sets
// deadlines on raw; Close interrupts blocked network I/O.
func newMessageConn(raw net.Conn, source io.Reader, clientSide bool, maxBytes, writeBuf int) (*messageConn, error) {
	if maxBytes <= 0 {
		return nil, ErrInvalidLimit
	}
	if source == nil {
		source = raw
	}
	state := ws.StateServerSide
	if clientSide {
		state = ws.StateClientSide
	}
	c := &messageConn{raw: raw, state: state, maxBytes: maxBytes, writeBuf: writeBuf}
	c.reader = wsutil.NewReader(source, state)
	c.reader.CheckUTF8 = true
	c.reader.OnIntermediate = func(h ws.Header, body io.Reader) error {
		// An io.EOF passed on, whether from reading the payload or from writing the answer,
		// would end the fragmented message as if it were complete.
		if err := c.control(h, body); !errors.Is(err, io.EOF) {
			return err
		}
		return io.ErrUnexpectedEOF
	}
	c.reader.OnContinuation = func(h ws.Header, _ io.Reader) error {
		if h.Length > int64(c.maxBytes)-c.total {
			return ErrTooLarge
		}
		c.total += h.Length
		return nil
	}
	return c, nil
}

// readMessage returns a reassembled text or binary message with owned data.
// Fragment headers are checked against the remaining message budget before their
// contents are buffered. Control frames do not consume the data-message budget.
// On error, partial data is discarded and the connection is closed.
func (c *messageConn) readMessage() (ws.OpCode, []byte, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()
	if c.closed.Load() || c.closing.Load() {
		return 0, nil, net.ErrClosed
	}
	for {
		h, err := c.reader.NextFrame()
		if err != nil {
			return 0, nil, c.failRead(err)
		}
		if h.OpCode.IsControl() {
			if err := c.control(h, c.reader); err != nil {
				return 0, nil, c.failRead(err)
			}
			continue
		}
		if h.Length > int64(c.maxBytes) {
			return 0, nil, c.fail(ErrTooLarge)
		}
		c.total = h.Length
		body, err := c.readBody(h.Length)
		if err != nil {
			return 0, nil, c.failRead(err)
		}
		return h.OpCode, body, nil
	}
}

// preallocated is the most that the header of a frame makes readBody allocate before the
// bytes that it announces have arrived.
const preallocated = 64 << 10

// readBody reads the data of the message whose first frame announces first bytes. A message
// of one frame is read into one allocation of its size, up to preallocated. Past that, and
// for the frames that continue a message, the buffer doubles when it is full of received
// bytes, or grows to the size announced so far when that is less: a peer cannot make the
// connection hold more than preallocated and twice the bytes it has sent.
func (c *messageConn) readBody(first int64) ([]byte, error) {
	body := make([]byte, 0, min(first, preallocated))
	for {
		n, err := c.reader.Read(body[len(body):cap(body)])
		body = body[:len(body)+n]
		if err == io.EOF {
			return body, nil
		}
		if err != nil {
			return nil, err
		}
		if len(body) == cap(body) {
			size := max(2*cap(body), 512)
			if c.total > int64(cap(body)) && c.total < int64(size) {
				size = int(c.total) // OnContinuation has bounded it by maxBytes
			}
			body = append(make([]byte, 0, size), body...)
		}
	}
}

// writeMessage sends one complete data message. It validates local input before
// writing anything; wsutil.Writer applies the endpoint's masking. The caller must
// not mutate data until writeMessage returns.
func (c *messageConn) writeMessage(op ws.OpCode, data []byte) error {
	return c.write(op, data, nil)
}

// write is writeMessage for the message of the packet of from, which it tells to the sink of
// the connection in the order of the writes; nil means that there is no packet.
func (c *messageConn) write(op ws.OpCode, data []byte, from *packetWriter) error {
	if op != ws.OpText && op != ws.OpBinary {
		return ErrMessageType
	}
	if len(data) > c.maxBytes {
		return ErrTooLarge
	}
	if op == ws.OpText && !utf8.Valid(data) {
		return wsutil.ErrInvalidUTF8
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closed.Load() || c.closing.Load() {
		return net.ErrClosed
	}
	if from != nil && from.c.sink != nil {
		from.c.sink.Wrote(from.ft, from.pt, from.buf.Bytes(), false)
	}
	if c.writeTimeout > 0 {
		c.arm(time.Now().Add(c.writeTimeout))
		defer c.arm(time.Time{})
	}
	size := c.writeBuf
	if size <= 0 {
		size = len(data) + ws.MaxHeaderSize
	}
	w := wsutil.GetWriter(c.raw, c.state, op, size)
	_, err := w.Write(data)
	if err == nil {
		err = w.Flush()
	}
	if err != nil {
		// w stays out of the pool, which all connections share: it holds the error.
		c.cut = true
		return c.fail(err)
	}
	wsutil.PutWriter(w)
	return nil
}

// arm sets the deadline of a message write, or clears it with the zero time.
func (c *messageConn) arm(d time.Time) {
	c.deadlineMu.Lock()
	defer c.deadlineMu.Unlock()
	c.armed = d
	_ = c.applyDeadline()
}

// setWriteDeadline sets the deadline of every write, which stays across message writes.
func (c *messageConn) setWriteDeadline(t time.Time) error {
	c.deadlineMu.Lock()
	defer c.deadlineMu.Unlock()
	c.userDeadline = t
	return c.applyDeadline()
}

// applyDeadline sets the earliest deadline on the socket; deadlineMu is held.
func (c *messageConn) applyDeadline() error {
	return c.raw.SetWriteDeadline(earlier(earlier(c.userDeadline, c.armed), c.closeBy))
}

// earlier returns the earlier of two deadlines, where the zero time means none.
func earlier(a, b time.Time) time.Time {
	if a.IsZero() || (!b.IsZero() && b.Before(a)) {
		return b
	}
	return a
}

// control handles one control frame. A close frame is answered under the write
// lock, which stays held until shutdown: a pending writer must not send data
// after the close reply. writeTimeout bounds the answer, as it bounds a message.
// The payload is read first, so that a failure after it is one of the answer.
func (c *messageConn) control(h ws.Header, body io.Reader) error {
	payload := make([]byte, h.Length) // at most 125 bytes, which the reader has checked
	if _, err := io.ReadFull(body, payload); err != nil {
		return err
	}
	if h.OpCode == ws.OpClose && validClose(payload) && !c.closed.Load() {
		c.peerClosed.Store(true)
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.writeTimeout > 0 {
		c.arm(time.Now().Add(c.writeTimeout))
		defer c.arm(time.Time{})
	}
	if err := wsutil.ControlFrameHandler(c.raw, c.state)(h, bytes.NewReader(payload)); err != nil {
		c.cut = true
		_ = c.shut()
		return err
	}
	return nil
}

// validClose reports whether a close frame with payload obeys RFC 6455.
func validClose(payload []byte) bool {
	return len(payload) == 0 || ws.CheckCloseFrameData(ws.ParseCloseFrameData(payload)) == nil
}

// failRead is fail for a failed read. A read that fails on an open connection, other than by
// a violation of the peer or at a deadline, has found the connection lost.
func (c *messageConn) failRead(err error) error {
	if !c.closed.Load() && closeStatus(err) == 0 && !errors.Is(err, os.ErrDeadlineExceeded) {
		c.peerClosed.Store(true)
	}
	return c.fail(err)
}

// fail closes the connection because of err and returns err. A violation by the
// peer is reported to it with a close status first.
func (c *messageConn) fail(err error) error {
	c.closeWith(closeStatus(err))
	if c.left.Load() && errors.Is(err, os.ErrDeadlineExceeded) {
		return net.ErrClosed // the deadline of Close
	}
	return err
}

// closeStatus maps a read failure to the close status owed to the peer, or zero
// when none is: I/O errors, a close the peer started and local errors.
func closeStatus(err error) ws.StatusCode {
	var protocol ws.ProtocolError
	switch {
	case errors.Is(err, ErrTooLarge):
		return ws.StatusMessageTooBig
	case errors.Is(err, wsutil.ErrInvalidUTF8):
		return ws.StatusInvalidFramePayloadData
	case errors.As(err, &protocol), errors.Is(err, ws.ErrHeaderLengthMSB),
		errors.Is(err, ws.ErrHeaderLengthUnexpected), errors.Is(err, ErrInvalidPacket):
		return ws.StatusProtocolError
	}
	return 0
}

// closeWith sends a close frame carrying code, unless code is zero, then closes
// the connection. The wait behind a stuck writer and the frame itself are
// bounded by closeTimeout. When the connection can half-close, the frame is
// followed by a FIN and the socket stays open for up to closeTimeout more to
// drain what the peer still sends: closing a TCP connection with unread data
// makes some stacks (Windows) reset it, which can discard the close frame
// before the peer has read it.
func (c *messageConn) closeWith(code ws.StatusCode) {
	if code != 0 && c.closing.CompareAndSwap(false, true) && !c.closed.Load() {
		c.draining.Store(true)
		c.deadlineMu.Lock()
		by := time.Now().Add(closeTimeout)
		c.closeBy = by // no later per-write deadline replaces it
		_ = c.applyDeadline()
		c.deadlineMu.Unlock()
		c.writeMu.Lock()
		frame := ws.NewCloseFrame(ws.NewCloseFrameBody(code, ""))
		if c.state.ClientSide() {
			frame = ws.MaskFrameInPlace(frame)
		}
		err := ws.WriteFrame(c.raw, frame)
		halfClosed := err == nil && c.halfClose(by)
		if !halfClosed {
			_ = c.closeNow()
		}
		c.writeMu.Unlock()
		if halfClosed {
			go c.drainAndClose()
		}
		return
	}
	_ = c.shut()
}

// drainAndClose discards what the peer still sends, until it closes, closeTimeout
// passes or a megabyte went by, then closes the socket.
func (c *messageConn) drainAndClose() {
	_ = c.raw.SetReadDeadline(time.Now().Add(closeTimeout))
	_, _ = io.CopyN(io.Discard, c.raw, 1<<20)
	_ = c.closeNow()
}

// Close is idempotent and does not wait for the read or write mutex. Reads and
// writes fail with net.ErrClosed from the call on, also those in progress. A
// connection that can half-close gets a close frame without a status and a FIN, as
// the Node server ends it, and its socket stays open to drain what the peer still
// sends: a close with unread data resets the connection, and a peer that sends at that
// moment can miss the reset on macOS and keep its end open. leave closes the socket
// within closeTimeout for the frame and closeTimeout for the drain. Another connection,
// and one that has failed, closes at once.
func (c *messageConn) Close() error {
	if _, ok := c.raw.(halfCloser); !ok {
		return c.shut()
	}
	c.deadlineMu.Lock()
	if c.draining.Load() || c.closed.Load() || !c.closing.CompareAndSwap(false, true) {
		c.deadlineMu.Unlock()
		return c.shut()
	}
	c.draining.Store(true)
	c.closed.Store(true)
	c.left.Store(true)
	past := time.Unix(1, 0) // ends the read and the write in progress
	c.closeBy = past
	_ = c.applyDeadline()
	_ = c.raw.SetReadDeadline(past)
	c.deadlineMu.Unlock()
	go c.leave()
	return nil
}

// halfCloser is a connection that can send a FIN and still read, as TCP and TLS do.
type halfCloser interface{ CloseWrite() error }

// halfClose sends the FIN, over TLS after a close_notify, until by, and reports whether it was sent.
func (c *messageConn) halfClose(by time.Time) bool {
	cw, ok := c.raw.(halfCloser)
	if !ok {
		return false
	}
	defer c.cutTLS(by)()
	return cw.CloseWrite() == nil
}

// cutTLS closes the connection under a TLS one at the time by, unless the func that it returns is
// called before: CloseWrite and Close of a tls.Conn give the write of their close_notify 5 s, whatever
// deadline is set. It does nothing for another connection.
func (c *messageConn) cutTLS(by time.Time) (stop func() bool) {
	if t, ok := c.raw.(interface{ NetConn() net.Conn }); ok {
		return time.AfterFunc(time.Until(by), func() { _ = t.NetConn().Close() }).Stop
	}
	return func() bool { return false }
}

// leave ends a connection that Close has marked closed. No read or write waits any more, so it
// gets the mutexes soon.
func (c *messageConn) leave() {
	c.writeMu.Lock()
	by := time.Now().Add(closeTimeout)
	if !c.cut {
		c.deadlineMu.Lock()
		c.closeBy = by
		_ = c.applyDeadline()
		c.deadlineMu.Unlock()
		frame := ws.NewCloseFrame(nil)
		if c.state.ClientSide() {
			frame = ws.MaskFrameInPlace(frame)
		}
		_ = ws.WriteFrame(c.raw, frame) // the FIN tells the peer too
	}
	halfClosed := c.halfClose(by)
	c.writeMu.Unlock()
	if !halfClosed {
		_ = c.closeNow()
		return
	}
	c.readMu.Lock() // the read in progress has to meet its deadline before the drain moves it
	defer c.readMu.Unlock()
	c.drainAndClose()
}

// setReadDeadline sets the deadline of the reads, unless Close has ended them.
func (c *messageConn) setReadDeadline(t time.Time) error {
	c.deadlineMu.Lock()
	defer c.deadlineMu.Unlock()
	if c.closed.Load() {
		return net.ErrClosed
	}
	return c.raw.SetReadDeadline(t)
}

// shut closes the socket at once, unless closeWith or leave is ending the connection.
func (c *messageConn) shut() error {
	if c.draining.Load() {
		c.closed.Store(true)
		return nil
	}
	return c.closeNow()
}

// closeNow marks the connection closed and closes the socket, over TLS within closeTimeout.
func (c *messageConn) closeNow() error {
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		defer c.cutTLS(time.Now().Add(closeTimeout))()
		c.closeErr = c.raw.Close()
	})
	return c.closeErr
}
