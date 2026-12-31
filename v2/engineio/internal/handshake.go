package internal

import (
	"context"
	"errors"
	"io"
	"net/http"
	"time"
)

// Handshake is a request that opens a session, between its start and its terminal hook.
type Handshake struct {
	Ctx     context.Context // of HandshakeStart
	Request *http.Request
	Start   time.Time
}

// The results of a handshake that its session reports itself.
const (
	HandshakeOK     = "ok"
	HandshakeClosed = "closed"
)

// ErrClosed is the error of a handshake whose session was closed before it was open.
var ErrClosed = errors.New("session closed during the handshake")

// Observe gives session, a *session.Session, the hooks of its server and the request that opens
// it, before any other goroutine sees the session. Package session sets it; engineio.Server
// calls it.
var Observe func(session io.Closer, hooks *SessionHooks, h Handshake)

// Open is InitSession for the handshake h of a session that has hooks. Exactly one HandshakeEnd
// comes from it, or from InitFailed.
var Open func(session io.Closer, h Handshake) error

// Abort closes session because of err, a failure of the server, in any state.
var Abort func(session io.Closer, err error)

// RequestEnded tells session that the request which opens it has ended. It aborts a session on
// polling whose OPEN packet was not in the answer: no other request can fetch it.
var RequestEnded func(session io.Closer)
