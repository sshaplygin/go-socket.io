package socketio

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"time"

	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

// ChainHooks returns hooks that call those of hs, or nil when they have none. The six Start hooks
// run from left to right, each with the context that the one before it returned. All others run
// from right to left, so that the observers unwind. Nil hooks and nil fields are skipped.
// ChainHooks copies the fields: a later change of a *Hooks has no effect on the result.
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
		ConnectStart:        chainStart(a.ConnectStart, b.ConnectStart),
		ConnectEnd:          chainEnd(a.ConnectEnd, b.ConnectEnd),
		Disconnect:          chainEnd(a.Disconnect, b.Disconnect),
		EventStart:          chainStart(a.EventStart, b.EventStart),
		EventEnd:            chainResult(a.EventEnd, b.EventEnd),
		Emit:                chainNotice(a.Emit, b.Emit),
		MessageQueued:       chainNotice(a.MessageQueued, b.MessageQueued),
		EmitStart:           chainStart(a.EmitStart, b.EmitStart),
		EmitEnd:             chainEnd(a.EmitEnd, b.EmitEnd),
		BroadcastStart:      chainStart(a.BroadcastStart, b.BroadcastStart),
		BroadcastEnd:        chainEnd(a.BroadcastEnd, b.BroadcastEnd),
		WriteBufferFull:     chainNotice(a.WriteBufferFull, b.WriteBufferFull),
		AdapterPublishStart: chainStart(a.AdapterPublishStart, b.AdapterPublishStart),
		AdapterPublishEnd:   chainEnd(a.AdapterPublishEnd, b.AdapterPublishEnd),
		AdapterReceiveStart: chainStart(a.AdapterReceiveStart, b.AdapterReceiveStart),
		AdapterReceiveEnd:   chainEnd(a.AdapterReceiveEnd, b.AdapterReceiveEnd),
	}
}

// chainStart chains two Start hooks. As in the three functions below, one of them can be nil.
func chainStart[I any](a, b func(context.Context, I) context.Context) func(context.Context, I) context.Context {
	switch {
	case a == nil:
		return b
	case b == nil:
		return a
	}
	return func(ctx context.Context, i I) context.Context { return b(a(ctx, i), i) }
}

// chainNotice chains two hooks that get an information type only.
func chainNotice[I any](a, b func(context.Context, I)) func(context.Context, I) {
	switch {
	case a == nil:
		return b
	case b == nil:
		return a
	}
	return func(ctx context.Context, i I) {
		b(ctx, i)
		a(ctx, i)
	}
}

// chainResult chains two hooks that get one more value.
func chainResult[I, R any](a, b func(context.Context, I, R)) func(context.Context, I, R) {
	switch {
	case a == nil:
		return b
	case b == nil:
		return a
	}
	return func(ctx context.Context, i I, r R) {
		b(ctx, i, r)
		a(ctx, i, r)
	}
}

// chainEnd chains two hooks that get two more values.
func chainEnd[I, R, S any](a, b func(context.Context, I, R, S)) func(context.Context, I, R, S) {
	switch {
	case a == nil:
		return b
	case b == nil:
		return a
	}
	return func(ctx context.Context, i I, r R, s S) {
		b(ctx, i, r, s)
		a(ctx, i, r, s)
	}
}

// LoggingHooks returns the hooks that write the records of a server to l, which passes through
// logger.Wrap; nil means logger.Log. docs/OBSERVABILITY.md lists the messages, levels and keys.
// Every record has the context of its hook. A server chains LoggingHooks of its own logger
// behind Options.Hooks. Every field of the result is set.
func LoggingHooks(l *slog.Logger) *Hooks {
	log := recorder{logger.Wrap(l)}
	return &Hooks{
		ConnectStart: func(ctx context.Context, s SocketInfo) context.Context {
			if log.Enabled(ctx, logger.LevelTrace) {
				log.write(ctx, logger.LevelTrace, "socketio: namespace connect start", nil, socketAttrs(s))
			}
			return ctx
		},
		ConnectEnd: func(ctx context.Context, s SocketInfo, err error, d time.Duration) {
			if log.Enabled(ctx, slog.LevelDebug) {
				log.write(ctx, slog.LevelDebug, "socketio: namespace connect", err, socketAttrs(s), slog.Duration("duration", d))
			}
		},
		Disconnect: func(ctx context.Context, s SocketInfo, reason string, d time.Duration) {
			if log.Enabled(ctx, slog.LevelDebug) {
				log.write(ctx, slog.LevelDebug, "socketio: disconnect", nil, socketAttrs(s),
					slog.String("reason", reason), slog.Duration("duration", d))
			}
		},
		EventStart: func(ctx context.Context, e EventInfo) context.Context {
			if log.Enabled(ctx, logger.LevelTrace) {
				log.write(ctx, logger.LevelTrace, "socketio: event start", nil, eventAttrs(e))
			}
			return ctx
		},
		EventEnd: func(ctx context.Context, e EventInfo, r EventResult) {
			if !log.Enabled(ctx, logger.LevelTrace) {
				return
			}
			if r.AckQueued {
				log.write(ctx, logger.LevelTrace, "socketio: ack", nil, emitAttrs(EmitInfo{Socket: e.Socket, Event: e.Event}),
					slog.Uint64("ack_id", e.AckID), slog.String("dir", engineio.DirectionOut.String()))
			}
			log.write(ctx, logger.LevelTrace, "socketio: event", r.Err, eventAttrs(e),
				slog.String("result", r.Result), slog.Duration("duration", r.Duration))
		},
		Emit: func(ctx context.Context, e EmitInfo) {
			if log.Enabled(ctx, logger.LevelTrace) {
				log.write(ctx, logger.LevelTrace, "socketio: emit", nil, emitAttrs(e))
			}
		},
		MessageQueued: func(ctx context.Context, e EmitInfo) {
			if log.Enabled(ctx, logger.LevelTrace) {
				log.write(ctx, logger.LevelTrace, "socketio: message queued", nil, emitAttrs(e))
			}
		},
		EmitStart: func(ctx context.Context, e EmitInfo) context.Context {
			if log.Enabled(ctx, logger.LevelTrace) {
				log.write(ctx, logger.LevelTrace, "socketio: emit", nil, emitAttrs(e), slog.Uint64("ack_id", e.AckID))
			}
			return ctx
		},
		EmitEnd: func(ctx context.Context, e EmitInfo, err error, rtt time.Duration) {
			if log.Enabled(ctx, logger.LevelTrace) {
				log.write(ctx, logger.LevelTrace, "socketio: ack", err, emitAttrs(e),
					slog.Uint64("ack_id", e.AckID), slog.String("dir", engineio.DirectionIn.String()), slog.Duration("rtt", rtt))
			}
		},
		BroadcastStart: func(ctx context.Context, b BroadcastInfo) context.Context {
			if log.Enabled(ctx, logger.LevelTrace) {
				log.write(ctx, logger.LevelTrace, "socketio: broadcast start", nil, broadcastAttrs(b))
			}
			return ctx
		},
		BroadcastEnd: func(ctx context.Context, b BroadcastInfo, r BroadcastResult, err error) {
			if log.Enabled(ctx, logger.LevelTrace) {
				log.write(ctx, logger.LevelTrace, "socketio: broadcast", err, broadcastAttrs(b),
					slog.Int("recipients", r.LocalRecipients), slog.Bool("published", r.Published))
			}
		},
		WriteBufferFull: func(ctx context.Context, s SocketInfo) {
			if log.Enabled(ctx, slog.LevelWarn) {
				log.write(ctx, slog.LevelWarn, "socketio: unhandled error", ErrWriteBufferFull, socketAttrs(s))
			}
		},
		AdapterPublishStart: func(ctx context.Context, m AdapterMessage) context.Context {
			return log.adapterStart(ctx, "socketio: adapter publish start", m)
		},
		AdapterPublishEnd: func(ctx context.Context, m AdapterMessage, err error, d time.Duration) {
			log.adapterEnd(ctx, "socketio: adapter publish end", m, err, d)
		},
		AdapterReceiveStart: func(ctx context.Context, m AdapterMessage) context.Context {
			return log.adapterStart(ctx, "socketio: adapter receive start", m)
		},
		AdapterReceiveEnd: func(ctx context.Context, m AdapterMessage, err error, d time.Duration) {
			log.adapterEnd(ctx, "socketio: adapter receive end", m, err, d)
		},
	}
}

// recorder writes the records of LoggingHooks. Its callers ask Enabled first, so that a record
// whose level is off costs no allocation.
type recorder struct{ *slog.Logger }

func (l recorder) write(ctx context.Context, level slog.Level, msg string, err error, attrs []slog.Attr, more ...slog.Attr) {
	attrs = append(attrs, more...)
	if err != nil {
		attrs = append(attrs, slog.Any("err", loggedError(err)))
	}
	l.LogAttrs(ctx, level, msg, attrs...)
}

func (l recorder) adapterStart(ctx context.Context, msg string, m AdapterMessage) context.Context {
	if l.Enabled(ctx, logger.LevelTrace) {
		l.write(ctx, logger.LevelTrace, msg, nil, adapterAttrs(m))
	}
	return ctx
}

func (l recorder) adapterEnd(ctx context.Context, msg string, m AdapterMessage, err error, d time.Duration) {
	if l.Enabled(ctx, logger.LevelTrace) {
		l.write(ctx, logger.LevelTrace, msg, err, adapterAttrs(m), slog.Duration("duration", d))
	}
}

// loggedError returns what a record can have of err: without the values of the payload of a peer
// when err comes from the decoding of one.
func loggedError(err error) any {
	var private *payloadError // also in the error of a handler that returns that of its EmitWithAck
	if errors.As(err, &private) {
		return private.logged()
	}
	return err
}

// The attributes below cut the names that a client can choose at loggedName bytes.

func socketAttrs(s SocketInfo) []slog.Attr {
	attrs := append(make([]slog.Attr, 0, 8), slog.String("sid", s.SID))
	if s.Namespace != "" {
		attrs = append(attrs, slog.String("nsp", clip(s.Namespace, loggedName)))
	}
	return attrs
}

func emitAttrs(e EmitInfo) []slog.Attr {
	return append(socketAttrs(e.Socket), slog.String("event", clip(e.Event, loggedName)))
}

func eventAttrs(e EventInfo) []slog.Attr {
	attrs := emitAttrs(EmitInfo{Socket: e.Socket, Event: e.Event})
	if e.NeedAck {
		attrs = append(attrs, slog.Uint64("ack_id", e.AckID))
	}
	return append(attrs, slog.Bool("handler_found", e.HandlerFound))
}

func broadcastAttrs(b BroadcastInfo) []slog.Attr {
	attrs := append(make([]slog.Attr, 0, 8), slog.String("nsp", b.Namespace), slog.String("event", clip(b.Event, loggedName)))
	if len(b.Rooms) > 0 {
		attrs = append(attrs, slog.String("rooms", roomNames(b.Rooms)))
	}
	if len(b.Except) > 0 {
		attrs = append(attrs, slog.String("except", roomNames(b.Except)))
	}
	return append(attrs, slog.Bool("local", b.Local))
}

func adapterAttrs(m AdapterMessage) []slog.Attr {
	return []slog.Attr{slog.String("nsp", m.Namespace), slog.String("kind", m.Kind), slog.Int("bytes", m.Bytes)}
}

// roomNames returns the names of rooms, separated by commas. It stops behind the length at which
// package logger cuts a value.
func roomNames(rooms []Room) string {
	var b strings.Builder
	for i, r := range rooms {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(string(r))
		if b.Len() > 1<<10 {
			break
		}
	}
	return b.String()
}

// silentHooks returns hooks of which every field is set and does nothing.
func silentHooks() *Hooks { return LoggingHooks(slog.New(slog.DiscardHandler)) }
