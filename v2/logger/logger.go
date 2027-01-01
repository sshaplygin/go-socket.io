// Package logger holds the log level control shared by every package of the
// library, the rules for its records, and Log, the logger of an instance
// without a logger of its own.
//
// # Variables
//
// Log writes to whatever slog.Default() is when a record is logged. Level is the
// library log level described below. To route library records, pass a logger as
// Logger of the Options of the Socket.IO server, with WithLogger of the Go client, as
// engineio.Options.Logger or as Logger of the engineio/client Dialer, or call
// slog.SetDefault; assigning Log bypasses Wrap.
//
// A Socket.IO server uses its Options.Logger for itself, its Engine.IO server and
// Namespace.Logger, else the Logger of its Options.Engine, else Log. A Go client uses its
// logger for its Engine.IO connection and every dial too.
//
// The records of an Engine.IO server, its sessions and its polling connections
// go to the logger of the server, and those of a dial and the client it returns
// to the logger of the Dialer. A polling connection that a transport of the
// application returns inside a type of its own is not recognized and keeps Log.
// The websocket transport and the packet codec log nothing: they return errors.
//
// # Runtime level
//
// The environment variable SOCKETIO_LOG_LEVEL is read once at program start.
// Accepted values, case-insensitive: error, warn, info, debug, trace. When it
// is set, Level decides which library records are enabled, regardless of the
// level configured on the application's handler, so an operator can turn on
// debug output of a running deployment without a rebuild. When it is unset,
// the application's handler decides. An invalid value logs one WARN,
// "logger: invalid level ignored" with the value under value, and behaves as
// unset. Applications can change Level at runtime with Level.Set, with or
// without the variable; Level.Set(LevelUnset) hands the decision back to the
// application's handler.
//
// The logger of an instance chooses where records go; it never chooses the
// level. Every logger the library uses is passed through Wrap, which keeps its
// handler, attributes and groups.
//
// # Handlers
//
// A log handler is code of the application. The engineio packages call it on the
// goroutine that has the record, without a lock, so it can close the server,
// session or client whose record it handles, and write to a session, where a write
// on polling waits for the next poll of the client. While it has the record of a
// packet, a ping or a pong ("engineio: packet", "engineio: ping", "engineio: pong"),
// and always in Enabled, it must return soon and must not write to a session: a
// writer or the reader can wait for it. It must not write to a client:
// a polling client can have the record on the goroutine that sends its writes, and
// such a write ends only with the client. A handler that blocks holds its goroutine
// and what waits for it, never another session:
//
//   - the caller that closes a session, or the timer that does, of a ping timeout
//     or of a PING that cannot be written: the session close record, written after
//     the connection is closed. For a session that Accept has not returned the
//     caller is Server.Close, or an Accept or a handshake that finds the server closed
//   - the reader of a session or client, inside NextReader: a session close that the
//     reader finds first and failures to close a reader or a connection
//   - the HTTP request: the start of a handshake or of an upgrade, a rejected
//     request, a failed POST or poll response; the request does not end before the
//     handler returns
//   - the handshake of a session: its end and the session open record; Accept
//     returns the session after them, and the session can be closed meanwhile
//   - the goroutines of an upgrade, and those of the polling client that send its
//     requests: the end of an upgrade and failures of either
//   - the goroutine that has read or written a packet, and the timer that sends the
//     PINGs: the packet, ping and pong records, at LevelTrace; a writer of messages, or
//     the reader, can wait while another goroutine has such a record of the session
//   - the caller that closes a client, the timer of a client that gets no PING, and
//     the goroutine that ends a polling client for its reader: a failure to close the
//     connection or to send the CLOSE packet
//   - the caller of Dial: a failed dial
//
// The handler of a Socket.IO server has the records of that layer too, also without a
// lock and on the goroutine that has the record: that of a CONNECT, the one that runs
// the handlers of a socket, the caller of an emit or a broadcast, the one on which an
// adapter delivers, and the reader for a refused CONNECT, one for which the application has
// neither hooks nor callbacks, a dropped packet and a failure that ends the session. On the
// reader it must return soon: the server reads no PONG of the client meanwhile, and the
// session can end with a ping timeout.
//
// The handler of a Go client, package client, has the records of the client and of its
// Engine.IO connection, also without a lock, and can call every method of the client. It is
// called on the goroutine that has the record: the reader for a dropped packet, a malformed one
// and a DISCONNECT that ends a reconnection, where it must return soon for the same reason; a
// timer for attachments that are late; the one that runs the callbacks and handlers for their errors and for a rejection; the caller of an
// emit that finds the queue full; the writer for a message that the transport refuses; and the
// one of a dial, for which Connect or the reconnection waits.
//
// WithAttrs and WithGroup of a handler are called without a lock too, for a new
// session and, before it leaves its old transport, for an upgraded one. One that
// blocks there until the time for the upgrade is over fails the upgrade.
//
// The session close record follows the session open record and those of an upgrade: when
// a session is closed while its open record is written or during an upgrade, the
// handshake or the upgrade writes the close record too. A call
// that closes a session otherwise returns after the close record; another Close, or a
// NextReader that fails because of that close, can return before it. The record of a
// failed request of a polling client can follow the return of Dial or NextReader.
//
// # Levels
//
// The library logs WARN, DEBUG and LevelTrace records; it logs no ERROR or INFO
// record. WARN marks a failure no caller receives, such as
// "socketio: unhandled error" or a rejected request (DEBUG for those that a client can
// repeat for a session that has ended or that it has broken).
// Expected closure (EOF, a closed connection, a peer close, a ping timeout and
// any failure after a close started), errors also returned to a caller or
// delivered to an OnError handler, and the boundary records (session open and
// close, upgrade, namespace connect, disconnect) are DEBUG. LevelTrace is for the
// handshake, packet and ping/pong lines, guarded by Enabled so that disabled trace
// logging does not allocate. The boundary, rejection and trace records of an Engine.IO
// server come from engineio.LoggingHooks, the namespace, event and adapter records from
// socketio.LoggingHooks; docs/OBSERVABILITY.md of the repository lists
// them with their levels and keys. Records an application logs through the deprecated
// Error and Info are its own.
//
// # Messages and keys
//
// Every library record has a constant message matching
//
//	^(engineio|socketio|logger): [a-z][a-z0-9 ]*$
//
// prefixed engineio for the engineio packages, socketio for the root package, the Go client,
// the parser and the Redis broadcast, and logger for this package. Attribute
// keys come only from this list:
//
//   - sid: the engine.io session id
//   - nsp: the namespace; the root namespace is "/"
//   - err: the error
//   - transport: the transport name, following upgrades
//   - remote_addr: the peer address
//   - reason: why a request was rejected, a session closed or a namespace
//     disconnected
//   - duration: how long a session was open or a handshake took
//   - event: the event name
//   - ack_id: the acknowledgement id
//   - type: the packet type
//   - value: an invalid setting, such as SOCKETIO_LOG_LEVEL
//   - result, from, to, dir, pkt_type, frame, bytes, payload, rtt: of the handshake,
//     upgrade, packet and pong records; see docs/OBSERVABILITY.md
//   - handler_found, recipients, published, rooms, except, local, kind, with result, dir, bytes
//     and rtt: of the event, acknowledgement, broadcast and adapter records of Socket.IO; see
//     the same file
//
// In every record logged through Log or a Wrap logger, a string value, or the
// text of an error value, longer than 1024 bytes is cut at a UTF-8 boundary to
// at most 1024 bytes ending in "...", at the top level and inside groups; a cut
// error reaches the handler as a string, and an error whose Error method panics
// reaches it unchanged.
//
// # Content
//
// The library logs no header, cookie or query of a request, and of a packet payload only
// what the PayloadRedactor of engineio.Options returns, when the application has set one
// and a preview size. A Socket.IO server has a redactor of its own and needs the size only
// (socketio.Options.PreviewExclude). Otherwise only err can quote a part of one, as described
// below. The user information, query and fragment of a URL are left out of err in the records of a
// client, and so is all detail about a URL that does not parse, whether it was given to
// Dial or came with a redirect. An err over 8 KiB is cut before that.
//
// Text that a peer or the application chose can appear in transport, which holds the
// name as the client sent it in the handshake start and request rejected records; in the
// sid of a rejected request; in remote_addr; in the reason that the application gives to
// CloseWithReason; in nsp when a client asks for a namespace that does not exist, up to a
// brace, with which a payload behind a forgotten comma begins; in the name of an event; and in err. An error can quote the fragment of a
// payload or of a header that does not parse, such as a number of the OPEN packet or a
// header line without a colon; the reason of a websocket close frame; the status line
// of a server that refuses a client; names in its TLS certificate; and whatever the
// error of a RequestChecker, of an event handler or of a transport of the application says.
// The err of an event or an acknowledgement whose payload does not decode has the position and
// the Go type and no value. The code and the message of the failure with which a client answers
// an emit are text of that client and are in err: in the record "socketio: ack" at LevelTrace
// and, when the handler of an event returns that failure, in "socketio: event" and, at WARN,
// "socketio: handler error". In the same way the records of a Go client can have the code and the
// message with which the server answers an emit, and the message, never the data, of a rejection.
//
// sid is a correlation key. While a session is open on polling, whoever knows its sid
// can read and send for it, and upgrade it, unless a RequestChecker prevents that.
// Protect logs accordingly. The library puts no other credential of a session in a
// record.
package logger

import (
	"context"
	"log/slog"
	"math"
	"os"
	"strings"
	"unicode/utf8"
)

// EnvLevel is the name of the environment variable that sets Level.
const EnvLevel = "SOCKETIO_LOG_LEVEL"

// LevelTrace is below slog.LevelDebug. Handlers render it as "DEBUG-4" unless
// they use ReplaceAttr.
const LevelTrace = slog.LevelDebug - 4

// maxValueBytes bounds the text of a string or error attribute value of a
// record logged through Log or a Wrap logger (see the package documentation).
const maxValueBytes = 1024

// LevelUnset is the value of Level while no override is active: the
// application's handler decides what is enabled.
const LevelUnset = slog.Level(math.MaxInt32)

// Level is the library log level. It starts at the value of SOCKETIO_LOG_LEVEL,
// or LevelUnset when the variable is unset or invalid. Setting it to any other
// level at runtime turns the override on; setting it to LevelUnset turns it off.
var Level = new(slog.LevelVar)

func overrideOn() bool { return Level.Level() != LevelUnset }

// Log is the fallback logger of an instance without a logger. It writes to
// whatever slog.Default() is when a record is logged, so an application's later
// slog.SetDefault applies to it.
var Log = slog.New(&levelHandler{next: &defaultHandler{}})

func init() {
	Level.Set(LevelUnset)
	value, ok := os.LookupEnv(EnvLevel)
	if !ok {
		return
	}
	lvl, valid := parseLevel(value)
	if !valid {
		Log.Warn("logger: invalid level ignored", "value", value)
		return
	}
	Level.Set(lvl)
}

func parseLevel(value string) (slog.Level, bool) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "error":
		return slog.LevelError, true
	case "warn":
		return slog.LevelWarn, true
	case "info":
		return slog.LevelInfo, true
	case "debug":
		return slog.LevelDebug, true
	case "trace":
		return LevelTrace, true
	}
	return 0, false
}

// ReplaceAttr renders LevelTrace as "TRACE". Pass it as
// slog.HandlerOptions.ReplaceAttr to the handler given to the library.
func ReplaceAttr(_ []string, a slog.Attr) slog.Attr {
	if a.Key == slog.LevelKey {
		if lvl, ok := a.Value.Any().(slog.Level); ok && lvl == LevelTrace {
			a.Value = slog.StringValue("TRACE")
		}
	}
	return a
}

// Wrap returns a logger over l's handler whose Enabled follows Level while
// Level is not LevelUnset, whether it was set by SOCKETIO_LOG_LEVEL or by
// Level.Set, and l's handler otherwise. The logger bounds the values of its
// records as the package documentation describes. A nil l means Log, which follows
// slog.Default() at log time. Wrapping an already wrapped logger returns it
// unchanged.
func Wrap(l *slog.Logger) *slog.Logger {
	if l == nil {
		return Log
	}
	if _, ok := l.Handler().(*levelHandler); ok {
		return l
	}
	return slog.New(&levelHandler{next: l.Handler()})
}

type levelHandler struct {
	next slog.Handler
}

func (h *levelHandler) Enabled(ctx context.Context, lvl slog.Level) bool {
	if overrideOn() {
		return lvl >= Level.Level()
	}
	return h.next.Enabled(ctx, lvl)
}

// Handle forwards unconditionally: Enabled has already decided, and the
// application's handler level must not hide library records under override.
// Values longer than maxValueBytes are cut first.
func (h *levelHandler) Handle(ctx context.Context, r slog.Record) error {
	long := false
	r.Attrs(func(a slog.Attr) bool {
		_, long = boundAttr(a)
		return !long
	})
	if long {
		bounded := slog.NewRecord(r.Time, r.Level, r.Message, r.PC)
		r.Attrs(func(a slog.Attr) bool {
			a, _ = boundAttr(a)
			bounded.AddAttrs(a)
			return true
		})
		r = bounded
	}
	return h.next.Handle(ctx, r)
}

func (h *levelHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	attrs, _ = boundAttrs(attrs)
	return &levelHandler{next: h.next.WithAttrs(attrs)}
}

// boundAttrs returns attrs, or a copy with each value bounded by boundAttr, and
// whether it bounded anything.
func boundAttrs(attrs []slog.Attr) ([]slog.Attr, bool) {
	var out []slog.Attr
	for i, a := range attrs {
		if b, cut := boundAttr(a); cut {
			if out == nil {
				out = append([]slog.Attr(nil), attrs...)
			}
			out[i] = b
		}
	}
	if out == nil {
		return attrs, false
	}
	return out, true
}

// boundAttr returns a with a string value, or the text of an error value, longer than
// maxValueBytes replaced by a string of that length ending in "..."; groups are bounded
// member by member. It reports whether it replaced anything.
func boundAttr(a slog.Attr) (slog.Attr, bool) {
	v := a.Value.Resolve()
	switch v.Kind() {
	case slog.KindString:
		if s := v.String(); len(s) > maxValueBytes {
			return slog.String(a.Key, cut(s)), true
		}
	case slog.KindAny:
		if err, ok := v.Any().(error); ok {
			if s, ok := errorText(err); ok && len(s) > maxValueBytes {
				return slog.String(a.Key, cut(s)), true
			}
		}
	case slog.KindGroup:
		if group, cut := boundAttrs(v.Group()); cut {
			return slog.Attr{Key: a.Key, Value: slog.GroupValue(group...)}, true
		}
	}
	return a, false
}

// errorText returns the text of err, or false if its Error method panics, as that of a
// nil pointer receiver does; the handler then formats the value as it would unwrapped.
func errorText(err error) (s string, ok bool) {
	defer func() {
		if recover() != nil {
			s, ok = "", false
		}
	}()
	return err.Error(), true
}

// cut returns the first bytes of s, at a UTF-8 boundary, followed by "...", in at most
// maxValueBytes bytes.
func cut(s string) string {
	const ellipsis = "..."
	n := maxValueBytes - len(ellipsis)
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n] + ellipsis
}

func (h *levelHandler) WithGroup(name string) slog.Handler {
	return &levelHandler{next: h.next.WithGroup(name)}
}

// defaultHandler delegates to slog.Default()'s handler at call time, applying
// the attributes and groups added through With/WithGroup on the way.
type defaultHandler struct {
	ops []func(slog.Handler) slog.Handler
}

// stderrHandler is used when slog.Default() is Log itself, which would
// otherwise recurse.
var stderrHandler = slog.NewTextHandler(os.Stderr, nil)

func (h *defaultHandler) base() slog.Handler {
	next := slog.Default().Handler()
	if lh, ok := next.(*levelHandler); ok {
		if _, self := lh.next.(*defaultHandler); self {
			return stderrHandler
		}
	}
	return next
}

func (h *defaultHandler) Enabled(ctx context.Context, lvl slog.Level) bool {
	return h.base().Enabled(ctx, lvl)
}

func (h *defaultHandler) Handle(ctx context.Context, r slog.Record) error {
	next := h.base()
	for _, op := range h.ops {
		next = op(next)
	}
	return next.Handle(ctx, r)
}

func (h *defaultHandler) with(op func(slog.Handler) slog.Handler) *defaultHandler {
	ops := make([]func(slog.Handler) slog.Handler, len(h.ops), len(h.ops)+1)
	copy(ops, h.ops)
	return &defaultHandler{ops: append(ops, op)}
}

func (h *defaultHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return h.with(func(n slog.Handler) slog.Handler { return n.WithAttrs(attrs) })
}

func (h *defaultHandler) WithGroup(name string) slog.Handler {
	return h.with(func(n slog.Handler) slog.Handler { return n.WithGroup(name) })
}

// Error logs msg with err at ERROR through Log. A nil err is logged as such.
//
// Deprecated: the library no longer calls Error. Use slog's methods on
// logger.Log or on the logger passed as engineio.Options.Logger instead.
func Error(msg string, err error) {
	Log.Error(msg, "err", err)
}

// Info logs msg with args at INFO through Log.
//
// Deprecated: the library no longer calls Info. Use slog's methods on
// logger.Log or on the logger passed as engineio.Options.Logger instead.
func Info(msg string, args ...interface{}) {
	Log.Info(msg, args...)
}
