package client

import (
	"context"
	"io"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/internal/sio"
)

// link is a dial of Connect, or a reconnection, that runs. The one that finds itself in Client.link
// when it has a result owns the client; for any other the client has ended meanwhile.
type link struct {
	cancel context.CancelFunc
	again  bool // a reconnection
}

// attempt is what the calls of Connect for one socket wait for.
type attempt struct {
	first bool        // of a Connect that no reconnection connects: the last call that leaves ends the socket
	calls int         // that wait
	limit *time.Timer // of WithTimeout, nil without
	done  chan struct{}
	err   error // the result, set before done is closed
}

// Connect connects the socket as Client.Connect does its namespace, on the session of the other
// sockets: it dials when there is none and no dial or reconnection runs.
//
// When ctx or WithTimeout ends a Connect that no other call for the socket shares, the socket has
// ended. The dial and the session go on for the other sockets. The server can still accept the
// CONNECT then: the client answers with a DISCONNECT, and a Connect meanwhile waits for that and
// sends its CONNECT after it.
//
// A Connect that finds a reconnection, or whose session is lost after the server had accepted any
// namespace on it, waits for the reconnection. WithTimeout does not bound that, and when ctx ends,
// the socket is connected all the same later, until Disconnect.
//
// The errors are those of Client.Connect, and one for a name that no namespace can have or for a
// payload of SetAuth that cannot be sent. An error ends this socket only, except that of a first
// dial, which ends every socket that waits for it.
func (s *Socket) Connect(ctx context.Context) error {
	left := ctx.Done() // before the call counts: a context can be code of the application
	a, err := s.join(ctx.Err())
	if a == nil {
		return err
	}
	select {
	case <-a.done:
		return a.err
	case <-left:
	}
	if s.leave(a) {
		return a.err
	}
	return ctx.Err()
}

// join returns the attempt that connects s, or nil and the result of Connect. It uses the open
// session, waits for the dial or the reconnection that runs, or starts a dial. gone is the error of
// the context of the caller.
func (s *Socket) join(gone error) (*attempt, error) {
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	switch {
	case s.state == connected:
		return nil, nil
	case gone != nil:
		return nil, gone
	case !s.wanted() && s.invalid != nil:
		return nil, s.invalid
	}
	if s.attempt == nil {
		s.attempt = &attempt{done: make(chan struct{})}
	}
	s.attempt.calls++
	if s.wanted() {
		return s.attempt, nil
	}
	s.state = expected
	a := s.attempt
	if s.c.link == nil || !s.c.link.again {
		a.first = true
		s.bound(a)
	}
	switch {
	case s.c.link != nil: // which greets
	case s.c.ses != nil:
		s.greet(s.c.ses)
	default:
		s.c.start()
	}
	return a, nil
}

// bound ends s after WithTimeout, unless a has its result then or waits for a reconnection. mu is
// held.
func (s *Socket) bound(a *attempt) {
	if s.c.options.timeout <= 0 {
		return
	}
	a.limit = time.AfterFunc(s.c.options.timeout, func() {
		s.c.mu.Lock()
		defer s.c.mu.Unlock()
		if s.attempt == a && a.first {
			s.quit(ErrConnectTimeout, "", false)
		}
	})
}

// leave takes a call out of a and reports whether a has a result. The last call that leaves ends
// the socket. A reconnection goes on without it.
func (s *Socket) leave(a *attempt) (settled bool) {
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	if s.attempt != a {
		return true
	}
	a.calls--
	switch {
	case a.calls > 0:
	case a.first:
		s.quit(socketio.ErrSocketClosed, "", false) // nobody is left who gets the error
	default:
		s.attempt = nil
	}
	return false
}

// settle gives err to the calls of Connect that wait for s. mu is held.
func (s *Socket) settle(err error) {
	a := s.attempt
	if a == nil {
		return
	}
	s.attempt = nil
	if a.limit != nil {
		a.limit.Stop()
	}
	a.err = err
	close(a.done)
}

// start starts a dial. mu is held.
func (c *Client) start() {
	ctx, cancel := context.WithCancel(context.Background())
	c.link = &link{cancel: cancel}
	go c.dial(ctx, c.link)
}

// dial is the goroutine of l. The transports, their hooks and the log handler are code of the
// application, which can end it with runtime.Goexit: that is a failed dial.
func (c *Client) dial(ctx context.Context, l *link) {
	var conn engineio.Conn
	err := errDialExited
	defer func() {
		// A panic of the application ends the process. Nothing else is done first.
		if cause := recover(); cause != nil {
			panic(cause)
		}
		c.dialed(l, conn, err)
	}()
	conn, err = c.dialer.DialContext(ctx, c.url, c.options.header)
}

// dialed takes the result of l.
func (c *Client) dialed(l *link, conn engineio.Conn, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case err == nil:
		if c.adopt(l, conn) {
			c.greet()
		}
	case c.link == l:
		c.shut(err, "", false)
	}
}

// adopt starts the session of conn, which l has dialed, and reports false when the client has ended
// meanwhile, and maybe connected again. mu is held.
func (c *Client) adopt(l *link, conn engineio.Conn) bool {
	if c.link != l {
		go hangUp(conn)
		return false
	}
	c.ses = &session{c: c, conn: conn.(engineConn), out: c.out}
	go c.ses.run(c.ses.read)
	go c.ses.run(c.ses.write)
	return true
}

// greet ends the work of the link: it sends the CONNECT of every socket that waits for the open
// session. mu is held.
func (c *Client) greet() {
	c.link.cancel()
	c.link = nil
	for s := c.base; s != nil; s = s.after {
		if s.state == expected {
			s.greet(c.ses)
		}
	}
}

// lose ends ses, whose connection cannot go on, for reason, unless the client has left ses
// already. The sockets wait for the next session when the client reconnects, and end otherwise. It
// reports whether ses was open, so that one caller logs the cause. mu is held.
func (c *Client) lose(ses *session, reason string) (open bool) {
	open = ses.state == sessionOpen
	ses.close()
	if !open {
		return false
	}
	if !c.options.reconnection || !ses.recovers {
		c.shut(lost(reason), reason, false)
		return true
	}
	c.detach()
	for s := c.base; s != nil; s = s.after {
		s.interrupt(reason)
	}
	if c.link == nil { // else OnReconnect runs, and its loop goes on
		c.reconnect()
	}
	return true
}

// shut ends the client: the link that runs and every socket that is or was to be connected. err is
// the result of Connect, and reason that of OnDisconnect. The session writes what is queued and
// closes. own tells that this side ends a client that could go on: a connected socket sends
// DISCONNECT, and the events that wait are discarded. It has no effect on a client that has
// nothing of these. mu is held.
func (c *Client) shut(err error, reason string, own bool) {
	if c.link != nil {
		c.link.cancel()
		c.link = nil
	}
	ses := c.ses
	if ses != nil {
		c.detach()
	}
	var farewells []sio.Group
	for s := c.base; s != nil; s = s.after {
		if own && s.state == connected {
			farewells = append(farewells, s.farewell)
		}
		s.end(err, reason, own)
	}
	if ses != nil {
		ses.drain(farewells)
	}
}

// detach takes the session from the client and makes the queue of the next one, which has the
// budget of what waits for it. mu is held.
func (c *Client) detach() {
	c.ses = nil
	c.out = sio.NewQueue(c.options.writeBufferSize, c.options.queueBytes)
	for s := c.base; s != nil; s = s.after {
		s.unanswered = false // on that session
		for _, e := range s.held {
			_ = c.out.Hold(e.group.Size()) // it fits: it had the same budget in the last queue
		}
	}
}

// hangUp closes conn, which can take a second over polling and can run code of a transport. Its
// error can have the URL, so nobody logs it: Engine.IO has its own records.
func hangUp(conn io.Closer) { _ = conn.Close() }
