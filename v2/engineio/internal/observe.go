package internal

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"
	"unicode/utf8"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
)

// SessionInfo has the fields of engineio.SessionInfo.
type SessionInfo struct{ SID, Transport, RemoteAddr string }

// PacketInfo has the fields of engineio.PacketInfo.
type PacketInfo struct {
	Type    packet.Type
	Frame   frame.Type
	Bytes   int
	Preview []byte
}

// SessionHooks are the hooks of a server that its sessions call; engineio.NewServer makes them
// once, with every func but Redact set. A session calls none of them under a lock.
type SessionHooks struct {
	// InitFailed reports a session whose OPEN packet could not be written. The session is
	// closed, for reason.
	InitFailed   func(h Handshake, s SessionInfo, reason string, err error)
	HandshakeEnd func(h Handshake, s SessionInfo, result string, err error)
	SessionOpen  func(ctx context.Context, s SessionInfo) context.Context
	SessionClose func(ctx context.Context, s SessionInfo, reason string, err error, d time.Duration)
	UpgradeStart func(ctx context.Context, s SessionInfo, from, to string) context.Context
	UpgradeEnd   func(ctx context.Context, s SessionInfo, from, to string, err error)
	PacketRead   func(ctx context.Context, s SessionInfo, p PacketInfo)
	PacketWrite  func(ctx context.Context, s SessionInfo, p PacketInfo)
	PingSent     func(ctx context.Context, s SessionInfo)
	PongReceived func(ctx context.Context, s SessionInfo, rtt time.Duration)

	// Settled tells the server that the session calls SessionClose no more: the hook has returned,
	// or the opening of the session has ended without SessionOpen, or in it. A session calls it
	// once, in a deferred call, so also when a hook or a log handler panics or ends the goroutine.
	Settled func()

	// ReadsPackets and WritesPackets tell that the application has a hook for the packets of
	// that direction. Without one only Log can have a use for them, at logger.LevelTrace.
	ReadsPackets, WritesPackets bool
	Log                         *slog.Logger

	// Redact, nil without previews, returns the preview of a packet, which is not cut yet.
	Redact       func(sid string, out bool, p PacketInfo, payload []byte) []byte
	PreviewBytes int
}

// PacketSink gets the packets that a connection writes.
type PacketSink interface {
	// Wrote takes a packet that goes to the network now, whether that succeeds or not. The
	// connection calls it under the lock that orders its writes; it blocks on nothing and
	// calls no hook. data must stay as it is, or be borrowed: then Wrote copies what it needs.
	Wrote(ft frame.Type, pt packet.Type, data []byte, borrowed bool)
	// Later calls the hooks on a goroutine of its own. A connection calls it after a packet of
	// its own making, or whose writer may have returned before Wrote; for the others the
	// session calls the hooks on the goroutine of the writer.
	Later()
	// WroteNoop is Wrote for the NOOP with which a connection answers a poll itself, on the
	// goroutine of the poll. The goroutine then calls Wait, which returns when the hook has had the
	// packet: a client can poll again and again, and the packets must not pile up.
	WroteNoop()
	Wait()
}

// PacketSource is a connection that tells its sink every packet that it writes. The session
// sets the sink before any other goroutine sees the connection.
type PacketSource interface{ SetPacketSink(PacketSink) }

// SetPayloadSink sets the sink of p, a *payload.Payload. Package payload sets it; package
// polling calls it.
var SetPayloadSink func(p io.Closer, sink PacketSink)

// SetRejected gives conn, a connection that a polling transport has accepted, the func that
// reports a request of the session that conn answers with an error. It does nothing for another
// connection. Package polling sets it; engineio.Server calls it.
var SetRejected func(conn io.Closer, rejected func(r *http.Request, reason string, err error))

// SetHandshake tells conn, a connection that a polling transport has accepted, that r opens its
// session. If the answer to r cannot have the OPEN packet, conn answers with an error and does not
// report it: the session has failed, which the server reports. It does nothing for another
// connection. Package polling sets it; engineio.Server calls it before it serves r.
var SetHandshake func(conn io.Closer, r *http.Request)

// FlushOpen is the FlushOutContext of p, a *payload.Payload, for the poll that opens the session:
// where that writes a NOOP, FlushOpen writes nothing and returns an error. Package payload sets it;
// package polling calls it.
var FlushOpen func(ctx context.Context, p io.Closer, w io.Writer) error

// ErrClosedBeforeWait is matched, with errors.Is, by the error that FlushPoll returns when the
// payload had already closed before the poll began to wait. Package payload returns it; package
// polling answers that poll as for an unknown sid.
var ErrClosedBeforeWait = errors.New("payload closed before the poll waited")

// FlushPoll is the FlushOutContext of p, a *payload.Payload, for a poll that does not open the
// session: where the payload had closed before the poll began to wait, it returns an error that
// matches ErrClosedBeforeWait in place of the error of the payload. Package payload sets it;
// package polling calls it.
var FlushPoll func(ctx context.Context, p io.Closer, w io.Writer) error

// The reasons of a rejected request; package engineio exports and documents them.
const (
	RejectBadEIO             = "bad eio"
	RejectBadTransport       = "bad transport"
	RejectChecker            = "checker"
	RejectUnknownSID         = "unknown sid"
	RejectBadHandshakeMethod = "bad handshake method"
	RejectAccept             = "accept"
	RejectNoHijacker         = "no hijacker"
	RejectInit               = "init"
	RejectBadUpgrade         = "bad upgrade"
	RejectBadMethod          = "bad method"
	RejectFlush              = "flush"
	RejectFlushAgain         = "flush again"
	RejectContentType        = "content type"
	RejectTooLarge           = "too large"
	RejectPost               = "post"
	RejectServerClosed       = "server closed"
)

// The results of an upgrade that failed.
const (
	UpgradeTimeout  = "timeout"
	UpgradeRejected = "rejected"
	UpgradeClosed   = "closed"
	UpgradeError    = "error"
)

// FailedUpgrade is the error of an upgrade that failed with Result.
type FailedUpgrade struct {
	Result string
	Err    error
}

func (e *FailedUpgrade) Error() string { return e.Err.Error() }

// Unwrap returns why the upgrade failed.
func (e *FailedUpgrade) Unwrap() error { return e.Err }

// maxTextBytes bounds a text that a hook gets, as package logger bounds the values of a record.
const maxTextBytes = 1024

// Bound returns s, or when it is longer than 1024 bytes its beginning and "..." in as many.
func Bound(s string) string {
	if len(s) <= maxTextBytes {
		return s
	}
	n := maxTextBytes - len("...")
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n] + "..."
}

// BoundError returns err, or when its text is longer than 1024 bytes an error with the text cut
// by Bound. errors.Is and errors.As find in it what they find in err, but it does not unwrap to
// err, so that an observer that prints the chain does not get the whole text. An error whose
// Error method panics is returned as it is.
func BoundError(err error) (bounded error) {
	if err == nil {
		return nil
	}
	defer func() {
		if recover() != nil {
			bounded = err
		}
	}()
	if text := err.Error(); len(text) > maxTextBytes {
		return boundError{Bound(text), err}
	}
	return err
}

type boundError struct {
	text string
	err  error
}

func (e boundError) Error() string        { return e.text }
func (e boundError) Is(target error) bool { return errors.Is(e.err, target) }
func (e boundError) As(target any) bool   { return errors.As(e.err, target) }
