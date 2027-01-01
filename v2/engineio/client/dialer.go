// Package client is the Engine.IO client: a Dialer that connects to an Engine.IO server
// over the transports it lists and returns the connection as an engineio.Conn.
package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

// defaultHandshakeTimeout is the bound of a zero Dialer.HandshakeTimeout.
const defaultHandshakeTimeout = 10 * time.Second

// Dialer is dialer configure.
type Dialer struct {
	Transports []transport.Transport

	// HandshakeTimeout bounds, for each transport tried, the dial, the websocket
	// handshake and the wait for the OPEN packet. A context of DialContext that ends
	// earlier ends the whole dial. When the timeout expires, the attempt fails
	// with an error that wraps os.ErrDeadlineExceeded; a shorter bound of the transport
	// fails it with the transport's own error. A *websocket.Transport is dialed
	// through a private copy whose HandshakeTimeout is the shorter of the two; the TCP
	// connect of its custom NetDial, which takes no context, is not bounded. For other
	// transports only the wait for OPEN is bounded. That wait is bounded through the
	// connection's SetReadDeadline, and an attempt fails when its connection cannot set
	// it; a negative value sets none. Bounds of the transport, such as the timeout of
	// the polling http.Client, apply too. Zero means 10 s; a negative value means no
	// bound.
	HandshakeTimeout time.Duration

	// Logger receives the records of a dial and of the client it returns, those of its
	// polling connection included. DialContext reads it once, so a later change applies to later
	// calls. nil means logger.Log, which writes to the slog.Default() of the time of the
	// record. It chooses the sink only: package logger owns the level, and says on which
	// goroutines a handler runs, what a record can hold, and which connections keep
	// logger.Log. The Transports are not changed.
	Logger *slog.Logger
}

// errInvalidURL stands for the error of url.Parse in the log: its text quotes parts of the
// URL, a password included. The caller of Dial gets the error itself.
var errInvalidURL = errors.New("invalid URL")

// errDialExited is the failure of a transport whose Dial ended its goroutine.
var errDialExited = errors.New("engineio: the dial ended its goroutine")

// Dial is DialContext without a context that ends. A Dial of a transport that ends its goroutine
// with runtime.Goexit then ends that of the caller.
func (d *Dialer) Dial(urlStr string, requestHeader http.Header) (engineio.Conn, error) {
	return d.DialContext(context.Background(), urlStr, requestHeader)
}

// DialContext connects to urlStr with requestHeader. It tries the last of the Transports first
// and the one before it when that fails, each within HandshakeTimeout, and returns the
// connection once the server has sent the OPEN packet. The connection implements SessionState.
//
// When ctx ends first, DialContext returns at once with an error that matches that of ctx and
// tries no further transport. A connection that is made nevertheless, by a transport that takes
// no context, is closed as soon as its Dial returns, on a goroutine that lives until then. A ctx
// that ends after DialContext has returned has no effect on the connection.
//
// The error of a failed transport can have the URL with its user information and query.
func (d *Dialer) DialContext(ctx context.Context, urlStr string, requestHeader http.Header) (engineio.Conn, error) {
	log := internal.ClientLogger(logger.Wrap(d.Logger))
	u, err := url.Parse(urlStr)
	if err != nil {
		log.Debug("engineio: parse url failed", "err", errInvalidURL)

		return nil, err
	}

	query := u.Query()
	query.Set("EIO", "4")
	u.RawQuery = query.Encode()

	a := attempt{url: *u, header: requestHeader.Clone(), timeout: d.HandshakeTimeout, log: log}
	if a.timeout == 0 {
		a.timeout = defaultHandshakeTimeout
	}

	for i := len(d.Transports) - 1; i >= 0; i-- {
		if err := ended(ctx); err != nil {
			return nil, err
		}
		a.transport = d.Transports[i]
		var c *client
		if c, err = a.run(ctx); err == nil {
			return c, nil
		}
		over := ended(ctx)
		if over != nil {
			err = over
		}
		dialFailed(log, i == 0 || over != nil, a.transport.Name(), err)
		if over != nil {
			return nil, err
		}
	}

	return nil, err
}

// ended returns the failure of a dial whose ctx has ended, or nil. A deadline counts from the
// moment in which it passes: a network operation that has it can fail before the timer of ctx runs.
func ended(ctx context.Context) error {
	err := ctx.Err()
	if deadline, ok := ctx.Deadline(); err == nil && ok && !time.Now().Before(deadline) {
		err = context.DeadlineExceeded
	}
	if err == nil {
		return nil
	}
	return fmt.Errorf("engineio: dial: %w", err)
}

// attempt is a dial with one transport.
type attempt struct {
	transport transport.Transport
	url       url.URL
	header    http.Header
	timeout   time.Duration // not zero; negative for no bound
	log       *slog.Logger
}

// run connects. The transport, its hooks and the log handler are code of the application that
// knows no ctx, so when ctx can end they run on a goroutine that run can leave behind. That
// goroutine hands its result over, or closes the connection when ctx has ended, in a deferred
// call, so a runtime.Goexit in that code is a failed dial.
func (a attempt) run(ctx context.Context) (*client, error) {
	if ctx.Done() == nil {
		return a.open(ctx)
	}
	type result struct {
		c   *client
		err error
	}
	results := make(chan result)
	go func() {
		r := result{err: errDialExited}
		defer func() {
			select {
			case results <- r:
			case <-ctx.Done():
				if r.c != nil {
					a.close(r.c)
				}
			}
		}()
		r.c, r.err = a.open(ctx)
	}()
	select {
	case r := <-results:
		return r.c, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// open dials and waits for OPEN. The end of ctx closes the connection, which ends the wait. A
// connection that does not open is closed, also when code of the application ends the goroutine.
func (a attempt) open(ctx context.Context) (c *client, err error) {
	var deadline time.Time
	if a.timeout > 0 {
		deadline = time.Now().Add(a.timeout)
	}
	conn, err := dial(ctx, withHandshakeTimeout(a.transport, a.timeout), a.url, a.header)
	defer func() {
		if c == nil && conn != nil {
			a.close(closerFunc(func() error { return closeSession(conn) }))
		}
	}()
	if err != nil {
		return nil, timedOut(err, deadline)
	}
	internal.SetLogger(conn, a.log)

	stop := context.AfterFunc(ctx, func() { _ = closeSession(conn) }) // the deferred call has the error
	defer stop()
	params, err := a.handshake(conn, deadline)
	if err == nil && !stop() {
		err = ctx.Err()
	}
	if err != nil {
		return nil, timedOut(err, deadline)
	}
	c = &client{conn: conn, params: params, transport: a.transport.Name(), log: a.log}
	c.startHeartbeat()
	return c, nil
}

// dial calls Dial of t, or DialContext when t is a *websocket.Transport. A DialContext of another
// type is not called: that type can embed a *websocket.Transport and have a Dial of its own.
func dial(ctx context.Context, t transport.Transport, u url.URL, header http.Header) (transport.Conn, error) {
	// u is a copy, because Dial rewrites the scheme and the query of its URL.
	if wt, ok := t.(*websocket.Transport); ok {
		return wt.DialContext(ctx, &u, header)
	}
	return t.Dial(&u, header)
}

// handshake waits for OPEN until deadline, the zero time meaning no bound.
func (a attempt) handshake(conn transport.Conn, deadline time.Time) (params transport.ConnParameters, err error) {
	if !deadline.IsZero() {
		if err = conn.SetReadDeadline(deadline); err != nil {
			return params, err
		}
	}
	if o, ok := conn.(Opener); ok {
		params, err = o.Open()
	} else {
		params, err = a.readOpen(conn)
	}
	if err == nil && !deadline.IsZero() {
		err = conn.SetReadDeadline(time.Time{})
	}
	return params, err
}

func (a attempt) readOpen(conn transport.Conn) (params transport.ConnParameters, err error) {
	_, pt, r, err := conn.NextReader()
	if err != nil {
		return params, err
	}
	if pt == packet.OPEN {
		params, err = transport.ReadConnParameters(r)
	} else {
		err = errors.New("invalid open")
	}
	if closeErr := r.Close(); closeErr != nil {
		a.log.Warn("engineio: close reader failed", "err", closeErr)
	}
	return params, err
}

// close closes c, whose error nobody gets.
func (a attempt) close(c io.Closer) {
	if err := c.Close(); err != nil {
		a.log.Debug("engineio: close connection failed", "err", err)
	}
}

type closerFunc func() error

func (f closerFunc) Close() error { return f() }

// withHandshakeTimeout returns t, or for a *websocket.Transport a copy whose
// HandshakeTimeout is the shorter of its own, zero meaning none, and timeout.
func withHandshakeTimeout(t transport.Transport, timeout time.Duration) transport.Transport {
	wt, ok := t.(*websocket.Transport)
	if !ok || timeout <= 0 || (wt.HandshakeTimeout > 0 && wt.HandshakeTimeout <= timeout) {
		return t
	}
	c := *wt
	c.HandshakeTimeout = timeout
	return &c
}

// timedOut returns err of an attempt whose deadline has passed as an error that wraps
// os.ErrDeadlineExceeded; other errors are returned unchanged.
func timedOut(err error, deadline time.Time) error {
	if deadline.IsZero() || time.Now().Before(deadline) || errors.Is(err, os.ErrDeadlineExceeded) {
		return err
	}
	return fmt.Errorf("%w: %w", os.ErrDeadlineExceeded, err)
}

// dialFailed logs a failed attempt with transport name: at DEBUG when the caller of the
// dialer gets err, as that of the last transport tried, and at WARN otherwise.
func dialFailed(log *slog.Logger, returned bool, name string, err error) {
	level := slog.LevelWarn
	if returned {
		level = slog.LevelDebug
	}
	if log.Enabled(context.Background(), level) {
		log.Log(context.Background(), level, "engineio: transport dial failed", "transport", name, "err", err)
	}
}
