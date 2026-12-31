package payload

import (
	"errors"
	"fmt"
	"os"
)

// Error is payload error.
type Error interface {
	Error() string
	Temporary() bool
}

// OpError is operation error.
type OpError struct {
	Op  string
	Err error
}

func newOpError(op string, err error) error {
	return &OpError{
		Op:  op,
		Err: err,
	}
}

func (e *OpError) Error() string {
	return fmt.Sprintf("%s: %s", e.Op, e.Err.Error())
}

// Unwrap returns the underlying error, so errors.Is finds ErrTooLarge and
// ErrInvalidPayload behind an OpError.
func (e *OpError) Unwrap() error { return e.Err }

// Temporary returns true if error can retry.
func (e *OpError) Temporary() bool {
	if oe, ok := e.Err.(Error); ok {
		return oe.Temporary()
	}
	return false
}

type retryError struct {
	err string
}

func (e retryError) Error() string {
	return e.err
}

func (e retryError) Temporary() bool {
	return true
}

var errPaused = retryError{"paused"}

// deadlineError is the error of a deadline set on the payload. It matches
// os.ErrDeadlineExceeded with errors.Is, but is not temporary: a retry fails too.
type deadlineError struct{}

func (deadlineError) Error() string { return "timeout" }

func (deadlineError) Is(target error) bool { return target == os.ErrDeadlineExceeded }

var errTimeout = deadlineError{}

// ErrOverlap is matched, with errors.Is, by the error of a FeedIn called while another one
// runs and of a FlushOut called while another one waits for packets.
var ErrOverlap = errors.New("overlap")

// errPollCancelled fails the payload when the request of a waiting poll is cancelled. The text is
// that of the Node server.
var errPollCancelled = errors.New("poll connection closed prematurely")

// errNotOpened ends the poll that opens a session when its request ends before the OPEN packet came.
var errNotOpened = errors.New("no packet for the poll that opens the session")

var errDetached = errors.New("writer detached")
