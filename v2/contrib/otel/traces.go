package otelsocketio

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
)

var producerOptions = []trace.SpanStartOption{trace.WithSpanKind(trace.SpanKindProducer)}

func rootOptions(kind trace.SpanKind, links ...trace.Link) []trace.SpanStartOption {
	return []trace.SpanStartOption{trace.WithNewRoot(), trace.WithSpanKind(kind), trace.WithLinks(links...)}
}

// handshake is what the context of a session has of its handshake: the span context and, made
// once for the session, the options of the spans that link to it.
type handshake struct {
	span                    trace.SpanContext
	upgrade, connect, event []trace.SpanStartOption
}

func newHandshake(sc trace.SpanContext, links ...trace.Link) *handshake {
	return &handshake{
		span:    sc,
		upgrade: rootOptions(trace.SpanKindInternal, links...),
		connect: rootOptions(trace.SpanKindServer, links...),
		event:   rootOptions(trace.SpanKindConsumer, links...),
	}
}

type handshakeKey struct{}

// noHandshake is for a context without a session, or without a span of its handshake.
var noHandshake = newHandshake(trace.SpanContext{})

func handshakeOf(ctx context.Context) *handshake {
	if h, ok := ctx.Value(handshakeKey{}).(*handshake); ok {
		return h
	}
	return noHandshake
}

// start starts a span and keeps it in the context under b. The span that is current in the
// context of the terminal hook can be another one, of a hook that the application chained.
func (b *bridge) start(ctx context.Context, name string, opts []trace.SpanStartOption) (context.Context, trace.Span) {
	ctx, span := b.tracer.Start(ctx, name, opts...)
	// A span that does not record needs no end. It must still hide that of an enclosing
	// operation, which the terminal hook would end otherwise.
	if span.IsRecording() || b.span(ctx) != nil {
		ctx = context.WithValue(ctx, b, span)
	}
	return ctx, span
}

// span returns the span that start put into ctx, or nil.
func (b *bridge) span(ctx context.Context) trace.Span {
	span, _ := ctx.Value(b).(trace.Span)
	return span
}

func end(span trace.Span, err error, attrs ...attribute.KeyValue) {
	if err != nil {
		text := errorText(err)
		attrs = append(attrs, attribute.String("error", text))
		span.SetStatus(codes.Error, text)
	}
	span.SetAttributes(attrs...)
	span.End()
}

// errorText returns the text of err. Its Error method is code of the application, and that of a
// nil pointer panics; a hook must not.
func errorText(err error) (s string) {
	defer func() {
		if recover() != nil {
			s = "error whose Error method panics"
		}
	}()
	return text(err.Error())
}

// maxText bounds a string of a span that a client can choose, as the server does for the
// strings of the Engine.IO hooks.
const maxText = 1024

// text returns s cut at maxText bytes, in valid UTF-8, which OTLP requires.
func text(s string) string {
	if len(s) > maxText {
		n := maxText
		for n > 0 && !utf8.RuneStart(s[n]) {
			n--
		}
		s = s[:n]
	}
	return strings.ToValidUTF8(s, "\uFFFD")
}

func (b *bridge) handshakeStart(ctx context.Context, r *http.Request) context.Context {
	if !trace.SpanContextFromContext(ctx).IsValid() {
		ctx = b.propagators.Extract(ctx, propagation.HeaderCarrier(r.Header))
	}
	ctx, _ = b.start(ctx, "engineio.handshake", []trace.SpanStartOption{
		trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(attribute.String("http.request.method", method(r.Method))),
	})
	return ctx
}

// method returns the value of http.request.method in the semantic conventions, which name a
// method that is not known _OTHER.
func method(m string) string {
	switch m {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch,
		http.MethodDelete, http.MethodConnect, http.MethodOptions, http.MethodTrace:
		return m
	}
	return "_OTHER"
}

func (b *bridge) handshakeEnd(ctx context.Context, s engineio.SessionInfo, r engineio.HandshakeResult) {
	b.metrics.handshake(ctx, s, r)
	if span := b.span(ctx); span != nil {
		attrs := []attribute.KeyValue{
			attribute.String("transport", s.Transport), attribute.String("remote_addr", s.RemoteAddr),
			attribute.String("result", r.Result),
		}
		if s.SID != "" {
			attrs = append(attrs, attribute.String("sid", s.SID))
		}
		err := r.Err
		if err == nil && r.Result != engineio.HandshakeResultOK {
			err = errors.New(r.Result)
		}
		end(span, err, attrs...)
	}
}

// sessionOpen keeps the span context of the handshake for links and for NewSlogHandler, and
// leaves no current span: that of the handshake has ended, and would otherwise be the parent
// of all that the application starts with the context of the session.
func (b *bridge) sessionOpen(ctx context.Context, s engineio.SessionInfo) context.Context {
	b.metrics.session(ctx, s.Transport, 1)
	if b.tracer == nil {
		return ctx
	}
	sc := trace.SpanContextFromContext(ctx)
	if span := b.span(ctx); span != nil {
		sc = span.SpanContext()
	}
	if sc.IsValid() {
		ctx = context.WithValue(ctx, handshakeKey{}, newHandshake(sc, trace.Link{SpanContext: sc}))
	}
	return trace.ContextWithSpanContext(ctx, trace.SpanContext{})
}

func (b *bridge) upgradeStart(ctx context.Context, s engineio.SessionInfo, from, to string) context.Context {
	ctx, span := b.start(ctx, "engineio.upgrade", handshakeOf(ctx).upgrade)
	if span.IsRecording() {
		span.SetAttributes(attribute.String("sid", s.SID), attribute.String("from", from), attribute.String("to", to))
	}
	return ctx
}

func (b *bridge) upgradeEnd(ctx context.Context, _ engineio.SessionInfo, from, to string, err error) {
	b.metrics.upgrade(ctx, from, to, err)
	if span := b.span(ctx); span != nil {
		end(span, err)
	}
}

func setSocket(span trace.Span, s socketio.SocketInfo, more ...attribute.KeyValue) {
	attrs := append(more, attribute.String("sid", s.SID), attribute.String("nsp", text(s.Namespace)))
	if s.SocketID != "" {
		attrs = append(attrs, attribute.String("socket_id", s.SocketID))
	}
	span.SetAttributes(attrs...)
}

func (b *bridge) connectStart(ctx context.Context, s socketio.SocketInfo) context.Context {
	ctx, span := b.start(ctx, "socketio.connect "+text(s.Namespace), handshakeOf(ctx).connect)
	if span.IsRecording() {
		setSocket(span, s)
	}
	return ctx
}

func (b *bridge) connectEnd(ctx context.Context, s socketio.SocketInfo, err error, _ time.Duration) {
	b.metrics.connect(ctx, s, err)
	if span := b.span(ctx); span != nil {
		if s.Pattern != "" && s.SocketID != "" { // the socket did not exist at the start, perhaps
			span.SetAttributes(attribute.String("socket_id", s.SocketID))
		}
		end(span, err)
	}
}

func (b *bridge) eventStart(ctx context.Context, e socketio.EventInfo) context.Context {
	ctx, span := b.start(ctx, "socketio.event "+text(e.Socket.Namespace)+" "+text(e.Event), handshakeOf(ctx).event)
	if span.IsRecording() {
		setSocket(span, e.Socket, attribute.String("event", text(e.Event)), attribute.Bool("handler_found", e.HandlerFound))
		if e.NeedAck {
			span.SetAttributes(attribute.Int64("ack_id", int64(e.AckID)))
		}
	}
	return ctx
}

func (b *bridge) eventEnd(ctx context.Context, e socketio.EventInfo, r socketio.EventResult) {
	b.metrics.event(ctx, e.Socket, b.receivedEvent(e), r)
	if span := b.span(ctx); span != nil {
		err := r.Err
		if err == nil && r.Result != socketio.EventResultOK {
			err = errors.New(r.Result)
		}
		end(span, err, attribute.String("result", r.Result))
	}
}

func (b *bridge) emitStart(ctx context.Context, e socketio.EmitInfo) context.Context {
	b.metrics.pendingAck(ctx, e.Socket, 1)
	if b.tracer == nil {
		return ctx
	}
	ctx, span := b.start(ctx, "socketio.emit "+text(e.Socket.Namespace)+" "+text(e.Event), producerOptions)
	if span.IsRecording() {
		setSocket(span, e.Socket, attribute.String("event", text(e.Event)), attribute.Int64("ack_id", int64(e.AckID)))
	}
	return ctx
}

func (b *bridge) emitEnd(ctx context.Context, e socketio.EmitInfo, err error, rtt time.Duration) {
	result := ackResult(err)
	b.metrics.pendingAck(ctx, e.Socket, -1)
	b.metrics.ack(ctx, e.Socket, b.sentEvent(e.Event), result, rtt)
	if span := b.span(ctx); span != nil {
		end(span, err, attribute.String("result", result))
	}
}

// ackResult returns the result of an emit with acknowledgement that ended with err.
func ackResult(err error) string {
	switch {
	case err == nil:
		return socketio.AckResultOK
	case errors.Is(err, socketio.ErrSocketClosed):
		return socketio.AckResultClosed
	case errors.Is(err, socketio.ErrAckTimeout), errors.Is(err, context.DeadlineExceeded):
		return socketio.AckResultTimeout
	case errors.Is(err, context.Canceled):
		return socketio.AckResultCanceled
	}
	return socketio.AckResultError
}

func (b *bridge) broadcastStart(ctx context.Context, i socketio.BroadcastInfo) context.Context {
	ctx, span := b.start(ctx, "socketio.broadcast "+text(i.Namespace)+" "+text(i.Event), producerOptions)
	if span.IsRecording() {
		span.SetAttributes(attribute.String("nsp", text(i.Namespace)), attribute.String("event", text(i.Event)),
			attribute.Int("rooms.count", len(i.Rooms)), attribute.Int("except.count", len(i.Except)),
			attribute.Bool("local", i.Local))
	}
	return ctx
}

func (b *bridge) broadcastEnd(ctx context.Context, i socketio.BroadcastInfo, r socketio.BroadcastResult, err error) {
	b.metrics.broadcast(ctx, i, r)
	if span := b.span(ctx); span != nil {
		end(span, err, attribute.Int("recipients", r.LocalRecipients), attribute.Bool("published", r.Published))
	}
}

func (b *bridge) adapterStart(ctx context.Context, operation string, m socketio.AdapterMessage, opts []trace.SpanStartOption) context.Context {
	ctx, span := b.start(ctx, "socketio.adapter."+operation+" "+text(m.Namespace), opts)
	if span.IsRecording() {
		span.SetAttributes(attribute.String("nsp", text(m.Namespace)), attribute.String("kind", m.Kind))
	}
	return ctx
}

func (b *bridge) adapterPublishStart(ctx context.Context, m socketio.AdapterMessage) context.Context {
	return b.adapterStart(ctx, "publish", m, producerOptions)
}

// adapterReceiveStart starts a trace: a message of a broker carries no trace context.
func (b *bridge) adapterReceiveStart(ctx context.Context, m socketio.AdapterMessage) context.Context {
	return b.adapterStart(ctx, "receive", m, noHandshake.event)
}

func (b *bridge) adapterPublishEnd(ctx context.Context, m socketio.AdapterMessage, err error, _ time.Duration) {
	b.adapterEnd(ctx, engineio.DirectionOut, m, err)
}

func (b *bridge) adapterReceiveEnd(ctx context.Context, m socketio.AdapterMessage, err error, _ time.Duration) {
	b.adapterEnd(ctx, engineio.DirectionIn, m, err)
}

func (b *bridge) adapterEnd(ctx context.Context, dir engineio.Direction, m socketio.AdapterMessage, err error) {
	b.metrics.adapterMessage(ctx, dir, m, err)
	if span := b.span(ctx); span != nil {
		end(span, err, attribute.Int("bytes", m.Bytes)) // the size of a publication is known at its end
	}
}
