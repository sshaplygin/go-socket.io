package client

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/payload"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
)

// Opener is client connection which need receive open message first.
type Opener interface {
	Open() (transport.ConnParameters, error)
}

// SessionCloser is an optional interface of the transport.Conn of a client, for a transport
// on which closing the connection does not tell the server that the session ends, as on
// polling. Close of the client then calls CloseSession instead of Close of the connection.
type SessionCloser interface {
	// CloseSession tells the server that the session ends and closes the connection. It
	// returns nil when the server could not be told: the session has ended for this side.
	//
	// An implementation must allow several calls, also concurrent ones and together with
	// Close, and tell the server at most once. It must make NextReader and the writers
	// return at once, although it can itself wait for the server, and it must return within
	// a bound of its own: the client sets none, and an application waits for it in Close.
	// Once Close has been called it sends nothing.
	CloseSession() error
}

// SessionState is an optional interface of an engineio.Conn, which the connections of Dialer
// implement. Its methods may be called concurrently.
type SessionState interface {
	// CloseReason returns the first cause of the end of the session, or "" while there is none.
	// It is set once NextReader has failed or Close has returned, and never changes:
	//
	//   - engineio.CloseTransportClose: the server sent CLOSE, or ended the websocket
	//     connection with a close frame or without one;
	//   - engineio.ClosePingTimeout: no PING arrived in time;
	//   - engineio.CloseTransportError: a request, a read or a write failed otherwise, or the
	//     server sent something that is no Engine.IO packet;
	//   - engineio.CloseForced: Close was called while there was no other cause.
	//
	// A failed write sets it too, before NextReader fails. That of a message that the transport
	// refuses, such as one over its limit, does not: the session goes on. A POST that fails ends a
	// session over polling after the poll in flight, for which the transport waits 1 s at most:
	// NextReader returns the messages of that poll first, and what is written meanwhile is not
	// sent.
	CloseReason() string

	// PingTimeout returns the pingTimeout of the OPEN packet, the time after which a side gives
	// up a peer that does not answer.
	PingTimeout() time.Duration
}

var _ SessionState = (*client)(nil)

// peerCloser is a connection, websocket, that knows that its peer has ended it.
type peerCloser interface{ PeerClosed() bool }

// closedConn is a connection, polling, that knows whether it is closed.
type closedConn interface{ Closed() bool }

// sendFailer is a connection, polling, that can lose its way to the server while it still reads.
type sendFailer interface{ SendFailed() <-chan struct{} }

type client struct {
	conn      transport.Conn
	params    transport.ConnParameters
	transport string
	log       *slog.Logger
	context   interface{}
	closeOnce sync.Once

	// pingTimer closes the client when no PING arrives within pingInterval +
	// pingTimeout, as the Node client does; each PING restarts it.
	mu        sync.Mutex // guards pingTimer, closed and reason
	pingTimer *time.Timer
	closed    bool
	reason    engineio.CloseReason // the first cause of the end, "" while there is none
}

// startHeartbeat starts the ping timeout once the OPEN packet is read.
func (c *client) startHeartbeat() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pingTimer = time.AfterFunc(c.params.PingInterval+c.params.PingTimeout, c.pingTimedOut)
}

func (c *client) pingTimedOut() {
	c.observe(engineio.ClosePingTimeout)
	if err := c.Close(); err != nil {
		c.log.Debug("engineio: close connection failed", "err", err)
	}
}

// restartHeartbeat restarts the ping timeout after a PING, unless the client is closed.
func (c *client) restartHeartbeat() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed && c.pingTimer != nil {
		c.pingTimer.Reset(c.params.PingInterval + c.params.PingTimeout)
	}
}

// readErr returns err, the failure of a read, marked as a ping timeout when the
// missing PING closed the client.
func (c *client) readErr(err error) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.reason == engineio.ClosePingTimeout {
		return fmt.Errorf("ping timeout: %w", err)
	}
	return err
}

// observe sets the reason unless a cause came first.
func (c *client) observe(reason engineio.CloseReason) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.reason == "" {
		c.reason = reason
	}
}

// lost observes the end of the connection by a failure.
func (c *client) lost() {
	if p, ok := c.conn.(peerCloser); ok && p.PeerClosed() {
		c.observe(engineio.CloseTransportClose)
		return
	}
	c.observe(engineio.CloseTransportError)
}

// wrote observes a non-nil err of a write, unless it is that of a message that the connection
// cannot carry, after which the session goes on. On polling such an error can also be the
// failure that has closed the connection.
func (c *client) wrote(err error) {
	if err == nil || refused(err) && !c.failed() {
		return
	}
	c.lost()
}

func refused(err error) bool {
	return errors.Is(err, payload.ErrInvalidPayload) || errors.Is(err, payload.ErrTooLarge) ||
		errors.Is(err, websocket.ErrInvalidPacket) || errors.Is(err, websocket.ErrTooLarge) ||
		errors.Is(err, transport.ErrInvalidFrame)
}

// failed reports whether the connection has ended by itself, which no read or write has to have
// met yet. It is also true once the client has closed the connection, which has a reason then.
func (c *client) failed() bool {
	if p, ok := c.conn.(peerCloser); ok && p.PeerClosed() {
		return true
	}
	p, ok := c.conn.(closedConn)
	return ok && p.Closed()
}

// CloseReason implements SessionState.
func (c *client) CloseReason() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return string(c.reason)
}

// SendFailed returns a channel that is closed when the connection learns, before a read or a write
// has failed, that it sends nothing any more, although NextReader still returns messages: over
// polling, when a POST has failed. It is nil for a connection that never does. Until the connection
// ends, the writers still return nil for what they take, so a caller that must not lose messages
// stops writing.
func (c *client) SendFailed() <-chan struct{} {
	if f, ok := c.conn.(sendFailer); ok {
		return f.SendFailed()
	}
	return nil
}

// PingTimeout implements SessionState.
func (c *client) PingTimeout() time.Duration { return c.params.PingTimeout }

func (c *client) SetContext(v interface{}) {
	c.context = v
}

func (c *client) Context() interface{} {
	return c.context
}

func (c *client) ID() string {
	return c.params.SID
}

func (c *client) Transport() string {
	return c.transport
}

// Close ends the session and closes the connection. On polling it waits for the packets
// already written and for the CLOSE packet to reach the server, at most one second; NextReader
// and the writers do not wait with it.
func (c *client) Close() error {
	if c.failed() {
		c.lost()
	}
	c.observe(engineio.CloseForced)
	c.stop()
	return closeSession(c.conn)
}

// closeSession closes conn and tells the server, as Close says.
func closeSession(conn transport.Conn) error {
	if sc, ok := conn.(SessionCloser); ok {
		return sc.CloseSession()
	}
	return conn.Close()
}

// closeFromReader is Close for the reader, which must not wait for CLOSE to reach the server.
// It cannot leave out CLOSE either: the reader can be the first to learn that the session ends.
func (c *client) closeFromReader() {
	c.stop()
	closeConn := func() {
		if err := c.Close(); err != nil {
			c.log.Debug("engineio: close connection failed", "err", err)
		}
	}
	if _, ok := c.conn.(SessionCloser); ok {
		go closeConn() // ends within the bound of Close
		return
	}
	closeConn()
}

// stop ends the heartbeat.
func (c *client) stop() {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		if c.pingTimer != nil {
			c.pingTimer.Stop()
		}
		c.mu.Unlock()
	})
}

// NextReader returns the next MESSAGE and answers each PING read before it with PONG;
// it is the client's only reader. A caller that does not call it for longer than
// pingInterval + pingTimeout, or holds a reader open that long, misses PINGs: the
// client then closes, as on a silent server, and NextReader fails with "ping timeout".
func (c *client) NextReader() (frame.Type, io.ReadCloser, error) {
	for {
		ft, pt, r, err := c.conn.NextReader()
		if err != nil {
			c.lost()
			return 0, nil, c.readErr(err)
		}

		switch pt {
		case packet.PING:
			// Answer with PONG, as the Node client does. A failure closes the client, as
			// engine.io-client closes on a transport error, and reaches the reader.
			if err = r.Close(); err != nil {
				c.log.Debug("engineio: close reader failed", "err", err)
			}
			c.restartHeartbeat()
			w, err := c.conn.NextWriter(frame.String, packet.PONG)
			if err == nil {
				err = w.Close()
			}
			if err != nil {
				c.lost()
				c.closeFromReader()
				return 0, nil, c.readErr(err)
			}
			continue

		case packet.CLOSE:
			// The server has ended the session: it is not told.
			c.observe(engineio.CloseTransportClose)
			c.stop()
			if err = c.conn.Close(); err != nil {
				c.log.Debug("engineio: close connection failed", "err", err)
			}

			return 0, nil, io.EOF

		case packet.MESSAGE:
			return ft, r, nil
		}

		// Transports keep a read failure, so the next NextReader returns it: DEBUG.
		if err = r.Close(); err != nil {
			c.log.Debug("engineio: close reader failed", "err", err)
		}
	}
}

func (c *client) NextWriter(typ frame.Type) (io.WriteCloser, error) {
	w, err := c.conn.NextWriter(typ, packet.MESSAGE)
	if err != nil {
		c.wrote(err)
		return nil, err
	}
	return frameWriter{w, c}, nil
}

// frameWriter observes the failures of a write.
type frameWriter struct {
	io.WriteCloser
	c *client
}

func (w frameWriter) Write(p []byte) (int, error) {
	n, err := w.WriteCloser.Write(p)
	w.c.wrote(err)
	return n, err
}

func (w frameWriter) Close() error {
	err := w.WriteCloser.Close()
	w.c.wrote(err)
	return err
}

func (c *client) URL() url.URL {
	return c.conn.URL()
}

func (c *client) LocalAddr() net.Addr {
	return c.conn.LocalAddr()
}

func (c *client) RemoteAddr() net.Addr {
	return c.conn.RemoteAddr()
}

func (c *client) RemoteHeader() http.Header {
	return c.conn.RemoteHeader()
}
