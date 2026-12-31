package engineio

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
)

// SessionInfo identifies an Engine.IO session in hook calls. SID is empty until the session has
// one; it lets its holder act for an open polling session. Transport is the name of a configured
// transport: that of the session, in PacketRead and PacketWrite that of the connection which
// carried the packet, and empty when a rejected handshake named no such transport. RemoteAddr
// is that of the request which opened the session; an upgrade does not change it.
type SessionInfo struct{ SID, Transport, RemoteAddr string }

// PacketInfo describes one Engine.IO packet in PacketRead and PacketWrite calls. Bytes is the
// size of the payload, without the packet type and before base64. Preview is empty unless
// Options.PayloadPreviewBytes and Options.PayloadRedactor are set; it is what the redactor
// returned, cut at PayloadPreviewBytes.
type PacketInfo struct {
	Type    packet.Type
	Frame   frame.Type
	Bytes   int
	Preview []byte
}

// Direction is the direction of a packet, seen from the server.
type Direction int

// The directions of a packet.
const (
	DirectionIn  Direction = iota // from the client
	DirectionOut                  // to the client
)

// String returns "in" or "out", the values of the key dir of a record.
func (d Direction) String() string {
	if d == DirectionIn {
		return "in"
	}
	return "out"
}

// PacketPayload is a packet for a PayloadRedactor. Payload holds all of it, without the packet
// type and before base64. The redactor must not modify it, nor keep it after its return.
type PacketPayload struct {
	SID       string
	Direction Direction
	Type      packet.Type
	Frame     frame.Type
	Payload   []byte
}

// PayloadRedactor returns what the hooks and the records can show of a packet, or nothing,
// which leaves PacketInfo.Preview empty. The result can be a part of p.Payload.
//
// While previews are on for a session, the redactor gets every packet of it, in the order of
// the packets of the session and direction, also across an upgrade. One goroutine at a time calls
// it for a session and direction; those of different sessions and directions call it
// concurrently. It runs before the hook of the packet, on the same goroutine and under the same
// rules as Hooks. After a panic the hook does not get the packet.
type PayloadRedactor func(p PacketPayload) []byte

// HandshakeResult is the terminal notification of a new-session handshake.
type HandshakeResult struct {
	Result   string
	Err      error
	Duration time.Duration
}

// CloseReason is the reason an Engine.IO session closed.
type CloseReason string

// The close reasons. SessionClose can also get a reason that the application gave to
// Lifecycle.CloseWithReason, cut at 1024 bytes. Options.PingTimeout says when a session ends with
// ClosePingTimeout; a read that fails after the read deadline of the heartbeat gives it too.
const (
	CloseTransportClose     CloseReason = "transport close"
	CloseTransportError     CloseReason = "transport error"
	ClosePingTimeout        CloseReason = "ping timeout"
	CloseForced             CloseReason = "forced close"
	CloseServerShuttingDown CloseReason = "server shutting down"
	CloseParseError         CloseReason = "parse error"
)

// The values of HandshakeResult.Result; there are no others. docs/OBSERVABILITY.md says when a
// handshake has which.
const (
	HandshakeResultOK           = "ok"
	HandshakeResultBadTransport = "bad_transport"
	HandshakeResultChecker      = "checker"
	HandshakeResultAccept       = "accept"
	HandshakeResultNoHijacker   = "no_hijacker"
	HandshakeResultInit         = "init"
	HandshakeResultTimeout      = "timeout"
	HandshakeResultClosed       = "closed"
)

// The values of UpgradeResult; there are no others.
const (
	UpgradeResultOK       = "ok"
	UpgradeResultTimeout  = internal.UpgradeTimeout  // the probe or UPGRADE did not come within UpgradeTimeout
	UpgradeResultRejected = internal.UpgradeRejected // the transport did not accept the request
	UpgradeResultClosed   = internal.UpgradeClosed   // the session ended first
	UpgradeResultError    = internal.UpgradeError    // the new connection failed or sent another packet
)

// UpgradeResult returns the result of the upgrade that ended with err, the error of the
// UpgradeEnd hook.
func UpgradeResult(err error) string {
	var failed *internal.FailedUpgrade
	switch {
	case err == nil:
		return UpgradeResultOK
	case errors.As(err, &failed):
		return failed.Result
	}
	return UpgradeResultError
}

// The reasons of the RequestRejected hook; there are no others. docs/OBSERVABILITY.md says when a
// request has which, and the level of its record.
const (
	RejectBadEIO             = internal.RejectBadEIO
	RejectBadTransport       = internal.RejectBadTransport
	RejectChecker            = internal.RejectChecker
	RejectUnknownSID         = internal.RejectUnknownSID
	RejectBadHandshakeMethod = internal.RejectBadHandshakeMethod
	RejectAccept             = internal.RejectAccept
	RejectNoHijacker         = internal.RejectNoHijacker
	RejectInit               = internal.RejectInit
	RejectBadUpgrade         = internal.RejectBadUpgrade
	RejectBadMethod          = internal.RejectBadMethod
	RejectFlush              = internal.RejectFlush
	RejectFlushAgain         = internal.RejectFlushAgain
	RejectContentType        = internal.RejectContentType
	RejectTooLarge           = internal.RejectTooLarge
	RejectPost               = internal.RejectPost
	RejectServerClosed       = internal.RejectServerClosed
)

// Hooks are the observer callbacks of a Server. A nil *Hooks and a nil field mean no observer.
// docs/OBSERVABILITY.md states the contract; in short:
//
//   - HandshakeStart, SessionOpen and UpgradeStart have exactly one HandshakeEnd, SessionClose
//     and UpgradeEnd, whose context derives from the one they returned. They must not return
//     nil. The values of the contexts of HandshakeStart and SessionOpen reach
//     Lifecycle.LifetimeContext and the hooks of the session, without cancellation.
//   - The hooks run on the goroutines of the requests, readers, writers and timers of the
//     session, under no lock, so they can close the session and the server. They must not
//     panic, because the server recovers no panic, nor call runtime.Goexit.
//   - PacketRead, PacketWrite, PingSent, PongReceived and the PayloadRedactor must return soon
//     and must not write to a session, nor wait for a goroutine that does: a writer and the
//     reader of the session wait for them. The same holds for a log handler while it has one
//     of their records, and always for its Enabled. The others can write to their session.
//   - What they get is borrowed for the call; a hook that keeps it must copy it. A string or an
//     error text is at most 1024 bytes long. The *http.Request is the original one, with its
//     credentials.
type Hooks struct {
	HandshakeStart  func(ctx context.Context, r *http.Request) context.Context
	HandshakeEnd    func(ctx context.Context, s SessionInfo, r HandshakeResult)
	RequestRejected func(ctx context.Context, r *http.Request, reason string, err error)
	SessionOpen     func(ctx context.Context, s SessionInfo) context.Context
	SessionClose    func(ctx context.Context, s SessionInfo, reason CloseReason, err error, d time.Duration)
	UpgradeStart    func(ctx context.Context, s SessionInfo, from, to string) context.Context
	UpgradeEnd      func(ctx context.Context, s SessionInfo, from, to string, err error)
	PacketRead      func(ctx context.Context, s SessionInfo, p PacketInfo)
	PacketWrite     func(ctx context.Context, s SessionInfo, p PacketInfo)
	PingSent        func(ctx context.Context, s SessionInfo)
	PongReceived    func(ctx context.Context, s SessionInfo, rtt time.Duration)
}

// ChainHooks returns hooks that call those of hs, or nil when they have none. HandshakeStart,
// SessionOpen and UpgradeStart run from left to right, each with the context that the one before
// it returned. All others run from right to left, so that the observers unwind. Nil hooks and nil
// fields are skipped. ChainHooks copies the fields: a later change of a *Hooks has no effect on
// the result.
func ChainHooks(hs ...*Hooks) *Hooks {
	var c Hooks
	for _, h := range hs {
		if h != nil {
			c = pairHooks(c, *h)
		}
	}
	if reflect.ValueOf(c).IsZero() {
		return nil
	}
	return &c
}

// pairHooks chains a and b, whose observer is to the right of that of a.
func pairHooks(a, b Hooks) Hooks {
	return Hooks{
		HandshakeStart: pair(a.HandshakeStart != nil, b.HandshakeStart != nil, a.HandshakeStart, b.HandshakeStart, func(ctx context.Context, r *http.Request) context.Context {
			return b.HandshakeStart(a.HandshakeStart(ctx, r), r)
		}),
		HandshakeEnd: pair(a.HandshakeEnd != nil, b.HandshakeEnd != nil, a.HandshakeEnd, b.HandshakeEnd, func(ctx context.Context, s SessionInfo, r HandshakeResult) {
			b.HandshakeEnd(ctx, s, r)
			a.HandshakeEnd(ctx, s, r)
		}),
		RequestRejected: pair(a.RequestRejected != nil, b.RequestRejected != nil, a.RequestRejected, b.RequestRejected, func(ctx context.Context, r *http.Request, reason string, err error) {
			b.RequestRejected(ctx, r, reason, err)
			a.RequestRejected(ctx, r, reason, err)
		}),
		SessionOpen: pair(a.SessionOpen != nil, b.SessionOpen != nil, a.SessionOpen, b.SessionOpen, func(ctx context.Context, s SessionInfo) context.Context {
			return b.SessionOpen(a.SessionOpen(ctx, s), s)
		}),
		SessionClose: pair(a.SessionClose != nil, b.SessionClose != nil, a.SessionClose, b.SessionClose, func(ctx context.Context, s SessionInfo, reason CloseReason, err error, d time.Duration) {
			b.SessionClose(ctx, s, reason, err, d)
			a.SessionClose(ctx, s, reason, err, d)
		}),
		UpgradeStart: pair(a.UpgradeStart != nil, b.UpgradeStart != nil, a.UpgradeStart, b.UpgradeStart, func(ctx context.Context, s SessionInfo, from, to string) context.Context {
			return b.UpgradeStart(a.UpgradeStart(ctx, s, from, to), s, from, to)
		}),
		UpgradeEnd: pair(a.UpgradeEnd != nil, b.UpgradeEnd != nil, a.UpgradeEnd, b.UpgradeEnd, func(ctx context.Context, s SessionInfo, from, to string, err error) {
			b.UpgradeEnd(ctx, s, from, to, err)
			a.UpgradeEnd(ctx, s, from, to, err)
		}),
		PacketRead: pair(a.PacketRead != nil, b.PacketRead != nil, a.PacketRead, b.PacketRead, func(ctx context.Context, s SessionInfo, p PacketInfo) {
			b.PacketRead(ctx, s, p)
			a.PacketRead(ctx, s, p)
		}),
		PacketWrite: pair(a.PacketWrite != nil, b.PacketWrite != nil, a.PacketWrite, b.PacketWrite, func(ctx context.Context, s SessionInfo, p PacketInfo) {
			b.PacketWrite(ctx, s, p)
			a.PacketWrite(ctx, s, p)
		}),
		PingSent: pair(a.PingSent != nil, b.PingSent != nil, a.PingSent, b.PingSent, func(ctx context.Context, s SessionInfo) {
			b.PingSent(ctx, s)
			a.PingSent(ctx, s)
		}),
		PongReceived: pair(a.PongReceived != nil, b.PongReceived != nil, a.PongReceived, b.PongReceived, func(ctx context.Context, s SessionInfo, rtt time.Duration) {
			b.PongReceived(ctx, s, rtt)
			a.PongReceived(ctx, s, rtt)
		}),
	}
}

// pair returns both when a and b are set, and otherwise the one that is.
func pair[F any](hasA, hasB bool, a, b, both F) F {
	switch {
	case !hasA:
		return b
	case !hasB:
		return a
	}
	return both
}
