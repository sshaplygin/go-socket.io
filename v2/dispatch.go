package socketio

import (
	"context"
	"sync"
)

// work is the worker of a socket whose CONNECT ack was queued: the one goroutine that runs
// code of the application for it. Socket.finish starts it for OnDisconnect, so a socket
// without anything to run has no goroutine. Nothing of the application runs for the socket
// after OnDisconnect.
func (s *Socket) work() {
	defer s.nsp.srv.userCode.leave()
	s.calls.onDisconnect(context.WithoutCancel(s.ctx), s, s.reason)
}

// userCode counts the goroutines that run code of the application: the CONNECT tasks and the
// workers. Its lock is innermost.
type userCode struct {
	mu   sync.Mutex
	n    int
	none chan struct{} // closed when n is 0 again; nil while nobody waits for that
}

func (u *userCode) enter() {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.n++
}

func (u *userCode) leave() {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.n--; u.n == 0 && u.none != nil {
		close(u.none)
		u.none = nil
	}
}

// returned returns a channel that is closed once no such goroutine runs.
func (u *userCode) returned() <-chan struct{} {
	u.mu.Lock()
	defer u.mu.Unlock()
	none := u.none
	if none == nil {
		none = make(chan struct{})
		if u.n == 0 {
			close(none)
		} else {
			u.none = none
		}
	}
	return none
}
