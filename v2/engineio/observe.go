package engineio

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/internal"
	"github.com/sshaplygin/go-socket.io/v2/engineio/session"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

// LoggingHooks returns the hooks that write the records of a server to l, which passes through
// logger.Wrap; nil means logger.Log. docs/OBSERVABILITY.md lists the messages, levels and keys.
// Every record has the context of its hook. A server installs LoggingHooks for Options.Logger
// itself.
func LoggingHooks(l *slog.Logger) *Hooks {
	log := recorder{logger.Wrap(l)}
	return &Hooks{
		HandshakeStart: func(ctx context.Context, r *http.Request) context.Context {
			if log.Enabled(ctx, logger.LevelTrace) {
				log.write(ctx, logger.LevelTrace, "engineio: handshake start", nil,
					slog.String("transport", r.URL.Query().Get("transport")), slog.String("remote_addr", r.RemoteAddr))
			}
			return ctx
		},
		HandshakeEnd: func(ctx context.Context, s SessionInfo, r HandshakeResult) {
			if log.Enabled(ctx, logger.LevelTrace) {
				log.write(ctx, logger.LevelTrace, "engineio: handshake end", r.Err,
					slog.String("sid", s.SID), slog.String("transport", s.Transport), slog.String("remote_addr", s.RemoteAddr),
					slog.String("result", r.Result), slog.Duration("duration", r.Duration))
			}
		},
		RequestRejected: func(ctx context.Context, r *http.Request, reason string, err error) {
			level := rejectLevel(reason)
			if !log.Enabled(ctx, level) {
				return
			}
			query := r.URL.Query()
			attrs := []slog.Attr{slog.String("transport", query.Get("transport")), slog.String("remote_addr", r.RemoteAddr), slog.String("reason", reason)}
			if sid := query.Get("sid"); sid != "" {
				attrs = append(attrs, slog.String("sid", sid))
			}
			log.write(ctx, level, "engineio: request rejected", err, attrs...)
		},
		SessionOpen: func(ctx context.Context, s SessionInfo) context.Context {
			if log.Enabled(ctx, slog.LevelDebug) {
				log.write(ctx, slog.LevelDebug, "engineio: session open", nil,
					slog.String("sid", s.SID), slog.String("transport", s.Transport), slog.String("remote_addr", s.RemoteAddr))
			}
			return ctx
		},
		SessionClose: func(ctx context.Context, s SessionInfo, reason CloseReason, err error, d time.Duration) {
			if log.Enabled(ctx, slog.LevelDebug) {
				log.write(ctx, slog.LevelDebug, "engineio: session close", err,
					slog.String("sid", s.SID), slog.String("transport", s.Transport), slog.String("reason", string(reason)), slog.Duration("duration", d))
			}
		},
		UpgradeStart: func(ctx context.Context, s SessionInfo, from, to string) context.Context {
			if log.Enabled(ctx, slog.LevelDebug) {
				log.write(ctx, slog.LevelDebug, "engineio: upgrade start", nil,
					slog.String("sid", s.SID), slog.String("from", from), slog.String("to", to))
			}
			return ctx
		},
		UpgradeEnd: func(ctx context.Context, s SessionInfo, from, to string, err error) {
			if log.Enabled(ctx, slog.LevelDebug) {
				log.write(ctx, slog.LevelDebug, "engineio: upgrade end", err,
					slog.String("sid", s.SID), slog.String("from", from), slog.String("to", to))
			}
		},
		PacketRead:  func(ctx context.Context, s SessionInfo, p PacketInfo) { log.packet(ctx, s, DirectionIn, p) },
		PacketWrite: func(ctx context.Context, s SessionInfo, p PacketInfo) { log.packet(ctx, s, DirectionOut, p) },
		PingSent: func(ctx context.Context, s SessionInfo) {
			if log.Enabled(ctx, logger.LevelTrace) {
				log.write(ctx, logger.LevelTrace, "engineio: ping", nil, slog.String("sid", s.SID))
			}
		},
		PongReceived: func(ctx context.Context, s SessionInfo, rtt time.Duration) {
			if log.Enabled(ctx, logger.LevelTrace) {
				log.write(ctx, logger.LevelTrace, "engineio: pong", nil, slog.String("sid", s.SID), slog.Duration("rtt", rtt))
			}
		},
	}
}

// recorder writes the records of LoggingHooks. Its callers ask Enabled first, so that a record
// whose level is off costs no allocation.
type recorder struct{ *slog.Logger }

func (l recorder) write(ctx context.Context, level slog.Level, msg string, err error, attrs ...slog.Attr) {
	if err != nil {
		attrs = append(attrs, slog.Any("err", err))
	}
	l.LogAttrs(ctx, level, msg, attrs...)
}

func (l recorder) packet(ctx context.Context, s SessionInfo, dir Direction, p PacketInfo) {
	if !l.Enabled(ctx, logger.LevelTrace) {
		return
	}
	ft := "text"
	if p.Frame == frame.Binary {
		ft = "binary"
	}
	attrs := []slog.Attr{
		slog.String("sid", s.SID), slog.String("dir", dir.String()), slog.String("pkt_type", p.Type.String()),
		slog.String("frame", ft), slog.Int("bytes", p.Bytes),
	}
	if len(p.Preview) > 0 {
		attrs = append(attrs, slog.String("payload", string(p.Preview)))
	}
	l.write(ctx, logger.LevelTrace, "engineio: packet", nil, attrs...)
}

// rejectLevel is DEBUG for the requests that a client can send again and again for a session
// that has ended or that it has just broken, and for a handshake with a closed server, which every
// client tries again. It is WARN for all others.
func rejectLevel(reason string) slog.Level {
	switch reason {
	case RejectUnknownSID, RejectFlushAgain, RejectContentType, RejectTooLarge, RejectPost, RejectServerClosed:
		return slog.LevelDebug
	}
	return slog.LevelWarn
}

// boundHooks returns the hooks of the application with the bound of internal.Bound on the
// texts that do not have it yet.
func boundHooks(h *Hooks) *Hooks {
	if h == nil {
		return nil
	}
	b := *h
	if end := h.HandshakeEnd; end != nil {
		b.HandshakeEnd = func(ctx context.Context, s SessionInfo, r HandshakeResult) {
			r.Err = internal.BoundError(r.Err)
			end(ctx, s, r)
		}
	}
	if rejected := h.RequestRejected; rejected != nil {
		b.RequestRejected = func(ctx context.Context, r *http.Request, reason string, err error) {
			rejected(ctx, r, reason, internal.BoundError(err))
		}
	}
	if closed := h.SessionClose; closed != nil {
		b.SessionClose = func(ctx context.Context, s SessionInfo, reason CloseReason, err error, d time.Duration) {
			closed(ctx, s, CloseReason(internal.Bound(string(reason))), internal.BoundError(err), d)
		}
	}
	if end := h.UpgradeEnd; end != nil {
		b.UpgradeEnd = func(ctx context.Context, s SessionInfo, from, to string, err error) {
			end(ctx, s, from, to, internal.BoundError(err))
		}
	}
	return &b
}

// observe sets the hooks of s and makes those that its sessions call.
func (s *Server) observe(opts *Options) {
	var o Options
	if opts != nil {
		o = *opts
	}
	h, opens := ChainHooks(boundHooks(o.Hooks), LoggingHooks(s.log)), o.Hooks != nil && o.Hooks.SessionOpen != nil
	s.hooks = h
	s.onRejected = func(r *http.Request, reason string, err error) { s.refuse(nil, r, reason, err) }
	s.sessionHooks = &internal.SessionHooks{
		InitFailed: s.initFailed,
		HandshakeEnd: func(hs internal.Handshake, i internal.SessionInfo, result string, err error) {
			s.endHandshake(hs, SessionInfo(i), result, err)
		},
		SessionOpen: func(ctx context.Context, i internal.SessionInfo) context.Context {
			got := h.SessionOpen(ctx, SessionInfo(i))
			if !opens { // LoggingHooks returns ctx
				return ctx
			}
			return context.WithoutCancel(got)
		},
		SessionClose: func(ctx context.Context, i internal.SessionInfo, reason string, err error, d time.Duration) {
			h.SessionClose(ctx, SessionInfo(i), CloseReason(reason), err, d)
		},
		UpgradeStart: func(ctx context.Context, i internal.SessionInfo, from, to string) context.Context {
			return h.UpgradeStart(ctx, SessionInfo(i), from, to)
		},
		UpgradeEnd: func(ctx context.Context, i internal.SessionInfo, from, to string, err error) {
			h.UpgradeEnd(ctx, SessionInfo(i), from, to, err)
		},
		PacketRead: func(ctx context.Context, i internal.SessionInfo, p internal.PacketInfo) {
			h.PacketRead(ctx, SessionInfo(i), PacketInfo(p))
		},
		PacketWrite: func(ctx context.Context, i internal.SessionInfo, p internal.PacketInfo) {
			h.PacketWrite(ctx, SessionInfo(i), PacketInfo(p))
		},
		PingSent: func(ctx context.Context, i internal.SessionInfo) { h.PingSent(ctx, SessionInfo(i)) },
		PongReceived: func(ctx context.Context, i internal.SessionInfo, rtt time.Duration) {
			h.PongReceived(ctx, SessionInfo(i), rtt)
		},
		Settled:       s.pending.leave,
		ReadsPackets:  o.Hooks != nil && o.Hooks.PacketRead != nil,
		WritesPackets: o.Hooks != nil && o.Hooks.PacketWrite != nil,
		Log:           s.log,
	}
	if redact := o.PayloadRedactor; redact != nil && o.PayloadPreviewBytes > 0 {
		s.sessionHooks.PreviewBytes = min(o.PayloadPreviewBytes, maxPreviewBytes)
		s.sessionHooks.Redact = func(sid string, out bool, p internal.PacketInfo, payload []byte) []byte {
			dir := DirectionIn
			if out {
				dir = DirectionOut
			}
			return redact(PacketPayload{SID: sid, Direction: dir, Type: p.Type, Frame: p.Frame, Payload: payload})
		}
	}
}

// errPanicked ends a handshake or an upgrade in which code of the application panicked.
var errPanicked = errors.New("panic in application code")

// handshake is a request that opens a session, until the session reports its end.
type handshake struct {
	internal.Handshake
	s     *Server
	info  SessionInfo
	stage string // the result if the application panics now
	ended bool
}

// startHandshake sets hs for r, a request for the named transport, and calls the HandshakeStart
// hook.
func (s *Server) startHandshake(hs *handshake, r *http.Request, reqTransport string) {
	*hs = handshake{s: s, stage: HandshakeResultChecker, info: SessionInfo{RemoteAddr: internal.Bound(r.RemoteAddr)}}
	if _, ok := s.transports.Get(reqTransport); ok {
		hs.info.Transport = reqTransport
	}
	hs.Request, hs.Start = r, time.Now()
	hs.Ctx = s.hooks.HandshakeStart(r.Context(), r)
}

// end calls the HandshakeEnd hook unless it has been called or the session calls it.
func (hs *handshake) end(result string, err error) {
	if !hs.ended {
		hs.ended = true
		hs.s.endHandshake(hs.Handshake, hs.info, result, err)
	}
}

func (s *Server) endHandshake(hs internal.Handshake, i SessionInfo, result string, err error) {
	s.hooks.HandshakeEnd(hs.Ctx, i, HandshakeResult{Result: result, Err: err, Duration: time.Since(hs.Start)})
}

// refuse calls the RequestRejected hook for r, and ends the handshake hs, nil when r is none.
func (s *Server) refuse(hs *handshake, r *http.Request, reason string, err error) {
	if hs == nil {
		s.hooks.RequestRejected(r.Context(), r, reason, err)
		return
	}
	hs.stage = handshakeResult(reason, err)
	s.hooks.RequestRejected(hs.Ctx, r, reason, err)
	hs.end(hs.stage, err)
}

// handshakeResult is the result of a handshake rejected for reason with err.
func handshakeResult(reason string, err error) string {
	switch reason {
	case RejectBadEIO, RejectBadTransport:
		return HandshakeResultBadTransport
	case RejectChecker:
		return HandshakeResultChecker
	case RejectNoHijacker:
		return HandshakeResultNoHijacker
	case RejectServerClosed:
		return HandshakeResultClosed
	}
	switch {
	case errors.Is(err, os.ErrDeadlineExceeded): // of the write of the 101 response or of OPEN
		return HandshakeResultTimeout
	case reason == RejectInit:
		return HandshakeResultInit
	}
	return HandshakeResultAccept
}

// initFailed removes and reports a session whose OPEN packet was not written.
func (s *Server) initFailed(hs internal.Handshake, i internal.SessionInfo, reason string, err error) {
	s.forget(i.SID)
	result := handshakeResult(RejectInit, err)
	if c := CloseReason(reason); c != CloseTransportError && c != CloseTransportClose {
		result = HandshakeResultClosed // the application or the server closed it meanwhile
	}
	if err != errPanicked {
		s.hooks.RequestRejected(hs.Ctx, hs.Request, RejectInit, err)
	}
	s.endHandshake(hs, SessionInfo(i), result, err)
}

// acceptUpgrade accepts r with t as the upgrade of ses, which has reserved it, and calls the
// UpgradeStart hook before. It returns nil when it has answered r with an error; the upgrade has
// then ended.
func (s *Server) acceptUpgrade(w http.ResponseWriter, r *http.Request, ses *session.Session, t transport.Transport) transport.Conn {
	reserved, started, failure := true, false, errPanicked // unless the code below says otherwise
	release := func() {
		if reserved {
			reserved = false
			internal.ReleaseUpgrade(ses)
		}
	}
	defer func() {
		if failure == nil {
			return
		}
		release()
		if started {
			internal.EndUpgrade(ses, &internal.FailedUpgrade{Result: internal.UpgradeRejected, Err: failure})
		}
	}()

	if started = internal.StartUpgrade(ses, t.Name()); !started {
		s.refuseUnknown(w, r)
		return nil
	}
	conn, err := t.Accept(w, r)
	if failure = err; err != nil {
		release() // before the answer, after which the client can upgrade again
		s.acceptFailed(w, r, nil, err, "")
		return nil
	}
	return conn
}
