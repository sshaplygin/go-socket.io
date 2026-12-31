package client

import (
	"context"
	"math"
	"math/rand/v2"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
)

// observers are the callbacks of a reconnection.
type observers struct {
	attempt func(int)
	opened  func(int)
	failed  func(error)
	gaveUp  func()
}

// OnReconnectAttempt sets the function that runs before each dial of a reconnection, after the
// delay; nil removes it. attempt is 1 for the first dial after the loss of a session.
//
// The four reconnect callbacks run one at a time, in order, on a goroutine of their own: those of
// OnConnect, OnDisconnect, OnError and the handlers can run at the same time. A callback that
// blocks holds up the reconnection, but neither Close nor a Connect after it. runtime.Goexit in one
// counts as its return, and a panic is not recovered. Close returns without waiting for one that
// runs; one that was due in that moment can still start.
//
// In this callback, in OnReconnect and in that of OnReconnectError, Connect waits for the
// reconnection that waits for the callback, so it returns only when its ctx ends or the client is
// closed.
func (c *Client) OnReconnectAttempt(f func(attempt int)) {
	c.observe(func(o *observers) { o.attempt = f })
}

// OnReconnect sets the function that runs when the dial with the number attempt has opened a
// session, before the client sends its CONNECT; nil removes it. The namespace is not connected yet:
// OnConnect follows after the ack of the server. A server closes a session whose CONNECT is late,
// so f returns soon. When the session is lost while f runs, the reconnection starts again at 1.
func (c *Client) OnReconnect(f func(attempt int)) {
	c.observe(func(o *observers) { o.opened = f })
}

// OnReconnectError sets the function that gets the error of each dial of a reconnection that
// fails; nil removes it. The error is ErrConnectTimeout after WithTimeout. The text of another one
// can have the address with its query, and the client does not log it.
func (c *Client) OnReconnectError(f func(err error)) {
	c.observe(func(o *observers) { o.failed = f })
}

// OnReconnectFailed sets the function that runs once when the last dial that
// WithReconnectionAttempts permits has failed, after the callback of OnReconnectError; nil removes
// it. The client has ended then: what waited for the connection is discarded, and a Connect, also
// one in f, starts a new connection.
func (c *Client) OnReconnectFailed(f func()) {
	c.observe(func(o *observers) { o.gaveUp = f })
}

func (c *Client) observe(change func(*observers)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	change(&c.observers)
}

// reconnectDelay returns the time before dial n, which counts from 1. sample is in [0, 1). It
// chooses the deviation and whether that is added, as in v1 and in backo2 of the Node client.
func (o *options) reconnectDelay(n int, sample float64) time.Duration {
	// A float, for which 2^100 ns is a number like any other: far past every maximum, also less its
	// deviation, and not infinite.
	delay := math.Ldexp(float64(o.reconnectionDelay), min(n-1, 100))
	if f := o.randomizationFactor; f > 0 && f <= 1 {
		deviation := math.Floor(sample * f * delay)
		if int(sample*10)&1 == 0 {
			deviation = -deviation
		}
		delay += deviation
	}
	if delay < float64(o.reconnectionDelayMax) {
		return time.Duration(delay)
	}
	return o.reconnectionDelayMax
}

// loop is a reconnection. Only its goroutine uses it, except for link, which Client.link has as long
// as the loop is wanted.
type loop struct {
	c    *Client
	link *link
	n    int      // of the dial
	step loopStep // the next one
	err  error    // of the last dial
	turn bool     // the loop has Client.turn
}

type loopStep int

const (
	loopQueue   loopStep = iota // wait for the end of the callbacks of an earlier loop
	loopRest                    // the delay
	loopAttempt                 // OnReconnectAttempt
	loopDial
	loopError  // OnReconnectError
	loopOpened // OnReconnect
	loopGreet  // the CONNECT
	loopGiveUp // OnReconnectFailed
)

// reconnect starts a loop. mu is held.
func (c *Client) reconnect() {
	ctx, cancel := context.WithCancel(context.Background())
	c.link = &link{cancel: cancel, again: true}
	go (&loop{c: c, link: c.link, n: 1}).run(ctx)
}

// run goes through the steps until the CONNECT is sent or the loop is no longer wanted. The
// callbacks, the transports and the log handler are code of the application, which can end the
// goroutine with runtime.Goexit. Another one then goes on with the next step, so each step names
// that one before such code runs.
func (r *loop) run(ctx context.Context) {
	over := false
	defer func() {
		if over {
			if r.turn {
				<-r.c.turn
			}
			return
		}
		// A panic of the application ends the process. Nothing else is done first.
		if cause := recover(); cause != nil {
			panic(cause)
		}
		go r.run(ctx)
	}()
	for r.next(ctx) {
	}
	over = true
}

// next does one step and reports whether another one follows.
func (r *loop) next(ctx context.Context) bool {
	c := r.c
	c.mu.Lock()
	wanted, calls := c.link == r.link, c.observers
	if wanted && r.step == loopGiveUp {
		c.shut(errReconnectFailed, "", false)
	}
	c.mu.Unlock()
	if !wanted {
		return false
	}
	switch r.step {
	case loopQueue:
		select {
		case c.turn <- struct{}{}:
			r.turn, r.step = true, loopRest
		case <-ctx.Done():
		}
	case loopRest:
		delay := time.NewTimer(c.options.reconnectDelay(r.n, rand.Float64()))
		defer delay.Stop()
		select {
		case <-delay.C:
			r.step = loopAttempt
		case <-ctx.Done():
		}
	case loopAttempt:
		r.step = loopDial
		if calls.attempt != nil {
			calls.attempt(r.n)
		}
	case loopDial:
		r.step, r.err = loopError, errDialExited
		conn, err := c.redial(ctx)
		if err != nil {
			r.err = err
			return true
		}
		c.mu.Lock()
		if c.adopt(r.link, conn) {
			c.ses.recovers = true
		}
		c.mu.Unlock()
		r.step = loopOpened
	case loopError:
		r.step = loopRest
		if limit := c.options.reconnectionAttempts; limit > 0 && r.n >= limit {
			r.step = loopGiveUp
		}
		r.n++
		if calls.failed != nil {
			calls.failed(r.err)
		}
	case loopOpened:
		r.step = loopGreet
		if calls.opened != nil {
			calls.opened(r.n)
		}
	case loopGreet:
		c.mu.Lock()
		defer c.mu.Unlock()
		switch {
		case c.link != r.link:
		case c.ses == nil: // lost while OnReconnect ran
			r.step, r.n = loopRest, 1
		default:
			c.greet()
		}
	case loopGiveUp:
		if calls.gaveUp != nil {
			calls.gaveUp()
		}
	}
	return true
}

// redial is a dial of a reconnection, which WithTimeout bounds up to the opening of the session.
func (c *Client) redial(ctx context.Context) (engineio.Conn, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if c.options.timeout > 0 {
		defer time.AfterFunc(c.options.timeout, cancel).Stop()
	}
	conn, err := c.dialer.DialContext(ctx, c.url, c.options.header)
	if err != nil && ctx.Err() != nil {
		return nil, ErrConnectTimeout // or the loop has ended, and nobody asks for the error
	}
	return conn, err
}
