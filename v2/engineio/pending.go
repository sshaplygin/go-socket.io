package engineio

import (
	"io"
	"sync"

	"github.com/sshaplygin/go-socket.io/v2/internal/eio"
)

func init() {
	eio.Settled = func(s io.Closer) <-chan struct{} { return s.(*Server).pending.settled }
}

// pending counts what eio.Settled names: the requests that can open a session and the sessions
// whose close has not been reported. Nothing enters it once the server is closed, except the
// session of a request that is in it.
type pending struct {
	mu      sync.Mutex
	n       int
	closed  bool
	settled chan struct{} // closed once closed is set and n is 0
}

// enter counts a request that can open a session, unless the server is closed: the request
// learns here, in one step, whether the server serves it and that Close waits for it.
func (p *pending) enter() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return false
	}
	p.n++
	return true
}

// add counts the session of a request that is in the count.
func (p *pending) add() {
	p.mu.Lock()
	p.n++
	p.mu.Unlock()
}

// leave takes a request or a session out of the count.
func (p *pending) leave() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.n--; p.n == 0 && p.closed {
		close(p.settled)
	}
}

// close marks the server as closed, once.
func (p *pending) close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	if p.closed = true; p.n == 0 {
		close(p.settled)
	}
}
