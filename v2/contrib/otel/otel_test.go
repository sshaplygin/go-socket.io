package otelsocketio_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	otelsocketio "github.com/sshaplygin/go-socket.io/v2/contrib/otel/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
)

const (
	parentTrace = "0af7651916cd43dd8448eb211c80319c"
	parentSpan  = "b7ad6b7169203331"
	traceparent = "00-" + parentTrace + "-" + parentSpan + "-01"
)

// fixture calls the hooks as the server does: each start before its end, with the context that
// the start returned.
type fixture struct {
	t        *testing.T
	engine   *engineio.Hooks
	socket   *socketio.Hooks
	spans    *tracetest.SpanRecorder
	provider *sdktrace.TracerProvider
	reader   *sdkmetric.ManualReader
}

func newFixture(t *testing.T, opts ...otelsocketio.Option) *fixture {
	f := &fixture{t: t, spans: tracetest.NewSpanRecorder(), reader: sdkmetric.NewManualReader()}
	f.provider = sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(f.spans))
	f.engine, f.socket = otelsocketio.NewHooks(append([]otelsocketio.Option{
		otelsocketio.WithTracerProvider(f.provider),
		otelsocketio.WithMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(f.reader))),
		otelsocketio.WithPropagators(propagation.TraceContext{}),
	}, opts...)...)
	return f
}

func (f *fixture) handshake(ctx context.Context, r *http.Request, s engineio.SessionInfo, result string, err error) context.Context {
	if start := f.engine.HandshakeStart; start != nil {
		ctx = start(ctx, r)
	}
	f.engine.HandshakeEnd(ctx, s, engineio.HandshakeResult{Result: result, Err: err, Duration: 2 * time.Millisecond})
	return ctx
}

// session returns the context of an open session.
func (f *fixture) session(s engineio.SessionInfo) context.Context {
	r := httptest.NewRequest(http.MethodGet, "/socket.io/", nil)
	r.Header.Set("Traceparent", traceparent)
	return f.engine.SessionOpen(f.handshake(r.Context(), r, s, engineio.HandshakeResultOK, nil), s)
}

func (f *fixture) upgrade(ctx context.Context, s engineio.SessionInfo, err error) {
	ctx = f.engine.UpgradeStart(ctx, s, "polling", "websocket")
	f.engine.UpgradeEnd(ctx, s, "polling", "websocket", err)
}

func (f *fixture) connect(ctx context.Context, s socketio.SocketInfo, err error) {
	ctx = f.socket.ConnectStart(ctx, s)
	f.socket.ConnectEnd(ctx, s, err, time.Millisecond)
}

func (f *fixture) event(ctx context.Context, e socketio.EventInfo, r socketio.EventResult, handler func(context.Context)) {
	ctx = f.socket.EventStart(ctx, e)
	if handler != nil {
		handler(ctx)
	}
	f.socket.EventEnd(ctx, e, r)
}

func (f *fixture) emit(ctx context.Context, e socketio.EmitInfo, err error) {
	ctx = f.socket.EmitStart(ctx, e)
	f.socket.MessageQueued(ctx, e)
	f.socket.EmitEnd(ctx, e, err, 3*time.Millisecond)
}

func (f *fixture) broadcast(ctx context.Context, b socketio.BroadcastInfo, r socketio.BroadcastResult, err error, adapter func(context.Context)) {
	ctx = f.socket.BroadcastStart(ctx, b)
	if adapter != nil {
		adapter(ctx)
	}
	f.socket.BroadcastEnd(ctx, b, r, err)
}

func (f *fixture) publish(ctx context.Context, m socketio.AdapterMessage, err error) {
	ctx = f.socket.AdapterPublishStart(ctx, socketio.AdapterMessage{Namespace: m.Namespace, Kind: m.Kind})
	f.socket.AdapterPublishEnd(ctx, m, err, time.Millisecond)
}

func (f *fixture) receive(ctx context.Context, m socketio.AdapterMessage, err error, dispatch func(context.Context)) {
	ctx = f.socket.AdapterReceiveStart(ctx, m)
	if dispatch != nil {
		dispatch(ctx)
	}
	f.socket.AdapterReceiveEnd(ctx, m, err, time.Millisecond)
}

func attributes(kvs []attribute.KeyValue) string {
	var out []string
	for _, kv := range kvs {
		out = append(out, string(kv.Key)+"="+kv.Value.String())
	}
	slices.Sort(out)
	return "{" + strings.Join(out, " ") + "}"
}

// ended renders the ended spans in the order of their ends, with the names of the parent and of
// the linked spans, and checks that no span was left open.
func (f *fixture) ended() []string {
	f.t.Helper()
	if s, e := len(f.spans.Started()), len(f.spans.Ended()); s != e {
		f.t.Errorf("%d spans started, %d ended", s, e)
	}
	names := map[trace.SpanID]string{{}: "none"}
	for _, s := range f.spans.Ended() {
		names[s.SpanContext().SpanID()] = s.Name()
	}
	var lines []string
	for _, s := range f.spans.Ended() {
		parent := names[s.Parent().SpanID()]
		if parent == "" {
			parent = s.Parent().SpanID().String()
		}
		line := fmt.Sprintf("%s: %s parent=%s", s.Name(), s.SpanKind(), parent)
		for _, l := range s.Links() {
			line += " link=" + names[l.SpanContext.SpanID()]
		}
		if st := s.Status(); st.Description != "" {
			line += fmt.Sprintf(" %s(%s)", st.Code, st.Description)
		}
		lines = append(lines, line+" "+attributes(s.Attributes()))
	}
	return lines
}

type point struct {
	name  string // kind, name and unit of the instrument
	attrs []attribute.KeyValue
	value string // of a histogram the count and the sum
}

func (f *fixture) points() []point {
	f.t.Helper()
	var data metricdata.ResourceMetrics
	if err := f.reader.Collect(context.Background(), &data); err != nil {
		f.t.Fatal(err)
	}
	var points []point
	for _, sm := range data.ScopeMetrics {
		for _, m := range sm.Metrics {
			add := func(kind string, set attribute.Set, value string) {
				points = append(points, point{strings.TrimSpace(kind + " " + m.Name + " " + m.Unit), set.ToSlice(), value})
			}
			switch d := m.Data.(type) {
			case metricdata.Sum[int64]:
				kind := "updown"
				if d.IsMonotonic {
					kind = "counter"
				}
				for _, p := range d.DataPoints {
					add(kind, p.Attributes, strconv.FormatInt(p.Value, 10))
				}
			case metricdata.Histogram[int64]:
				for _, p := range d.DataPoints {
					add("histogram", p.Attributes, fmt.Sprintf("%d/%d", p.Count, p.Sum))
				}
			case metricdata.Histogram[float64]:
				for _, p := range d.DataPoints {
					add("histogram", p.Attributes, fmt.Sprintf("%d/%.3f", p.Count, p.Sum))
				}
			default:
				f.t.Errorf("%s has data of type %T", m.Name, m.Data)
			}
		}
	}
	return points
}

func (f *fixture) series() []string {
	f.t.Helper()
	var lines []string
	for _, p := range f.points() {
		lines = append(lines, p.name+" "+attributes(p.attrs)+" "+p.value)
	}
	return lines
}

func compare(t *testing.T, got, want []string) {
	t.Helper()
	for _, line := range want {
		if !slices.Contains(got, line) {
			t.Errorf("missing %s", line)
		}
	}
	for _, line := range got {
		if !slices.Contains(want, line) {
			t.Errorf("unexpected %s", line)
		}
	}
	if !t.Failed() && len(got) != len(want) {
		t.Errorf("%d lines, want %d:\n%s", len(got), len(want), strings.Join(got, "\n"))
	}
}

var (
	onPolling   = engineio.SessionInfo{SID: "s1", Transport: "polling", RemoteAddr: "192.0.2.1:9"}
	onWebsocket = engineio.SessionInfo{SID: "s1", Transport: "websocket", RemoteAddr: "192.0.2.1:9"}
	chat        = socketio.SocketInfo{SID: "s1", SocketID: "c1", Namespace: "/chat"}
)

func TestSpans(t *testing.T) {
	const (
		linked = " parent=none link=engineio.handshake "
		socket = "nsp=/chat sid=s1 socket_id=c1}"
	)
	for name, tt := range map[string]struct {
		run  func(*fixture, context.Context)
		want []string
	}{
		"rejected handshake": {func(f *fixture, _ context.Context) {
			r := httptest.NewRequest("BREW", "/", nil)
			f.handshake(r.Context(), r, engineio.SessionInfo{RemoteAddr: "192.0.2.1:9"}, engineio.HandshakeResultBadTransport, errors.New("no such transport"))
		}, []string{"engineio.handshake: server parent=none Error(no such transport) {error=no such transport http.request.method=_OTHER remote_addr=192.0.2.1:9 result=bad_transport transport=}"}},
		"upgrades": {func(f *fixture, ctx context.Context) {
			f.upgrade(ctx, onPolling, errors.New("probe"))
			f.upgrade(ctx, onPolling, nil)
		}, []string{
			"engineio.upgrade: internal" + linked + "Error(probe) {error=probe from=polling sid=s1 to=websocket}",
			"engineio.upgrade: internal" + linked + "{from=polling sid=s1 to=websocket}",
		}},
		"connects": {func(f *fixture, ctx context.Context) {
			f.connect(ctx, chat, nil)
			f.connect(ctx, chat, errors.New("denied"))
			f.connect(ctx, socketio.SocketInfo{SID: "s1", Namespace: "/none"}, socketio.ErrUnknownNamespace)
		}, []string{
			"socketio.connect /chat: server" + linked + "{" + socket,
			"socketio.connect /chat: server" + linked + "Error(denied) {error=denied " + socket,
			"socketio.connect /none: server" + linked + "Error(Invalid namespace) {error=Invalid namespace nsp=/none sid=s1}",
		}},
		"events": {func(f *fixture, ctx context.Context) {
			found := socketio.EventInfo{Socket: chat, Event: "message", HandlerFound: true}
			f.event(ctx, found, socketio.EventResult{Result: socketio.EventResultOK}, nil)
			acked := found
			acked.NeedAck, acked.AckID = true, 7
			f.event(ctx, acked, socketio.EventResult{Result: socketio.EventResultOK, AckQueued: true}, nil)
			f.event(ctx, acked, socketio.EventResult{Result: socketio.EventResultClosed, Err: socketio.ErrSocketClosed}, nil)
			f.event(ctx, found, socketio.EventResult{Result: socketio.EventResultDecodeError, Err: errors.New("not a string")}, nil)
			f.event(ctx, socketio.EventInfo{Socket: chat, Event: "other"}, socketio.EventResult{Result: socketio.EventResultNoHandler}, nil)
		}, []string{
			"socketio.event /chat message: consumer" + linked + "{event=message handler_found=true nsp=/chat result=ok sid=s1 socket_id=c1}",
			"socketio.event /chat message: consumer" + linked + "{ack_id=7 event=message handler_found=true nsp=/chat result=ok sid=s1 socket_id=c1}",
			"socketio.event /chat message: consumer" + linked + "Error(socketio: socket closed) {ack_id=7 error=socketio: socket closed event=message handler_found=true nsp=/chat result=closed sid=s1 socket_id=c1}",
			"socketio.event /chat message: consumer" + linked + "Error(not a string) {error=not a string event=message handler_found=true nsp=/chat result=decode_error sid=s1 socket_id=c1}",
			"socketio.event /chat other: consumer" + linked + "Error(no_handler) {error=no_handler event=other handler_found=false nsp=/chat result=no_handler sid=s1 socket_id=c1}",
		}},
		"work of a handler": {func(f *fixture, ctx context.Context) {
			f.event(ctx, socketio.EventInfo{Socket: chat, Event: "message", HandlerFound: true}, socketio.EventResult{Result: socketio.EventResultOK}, func(ctx context.Context) {
				_, app := f.provider.Tracer("app").Start(ctx, "app.work")
				app.End()
				f.emit(ctx, socketio.EmitInfo{Socket: chat, Event: "ask", AckID: 3}, nil)
				f.emit(ctx, socketio.EmitInfo{Socket: chat, Event: "ask", AckID: 4}, fmt.Errorf("ask: %w", socketio.ErrAckTimeout))
				f.broadcast(ctx, socketio.BroadcastInfo{Namespace: "/chat", Event: "news", Rooms: []socketio.Room{"a", "b"}, Except: []socketio.Room{"c"}},
					socketio.BroadcastResult{LocalRecipients: 2, Published: true}, nil, func(ctx context.Context) {
						f.publish(ctx, socketio.AdapterMessage{Namespace: "/chat", Kind: socketio.AdapterMessageBroadcast, Bytes: 40}, nil)
					})
				f.broadcast(ctx, socketio.BroadcastInfo{Namespace: "/chat", Event: "news", Local: true},
					socketio.BroadcastResult{LocalRecipients: 1}, socketio.ErrWriteBufferFull, nil)
			})
		}, []string{
			"app.work: internal parent=socketio.event /chat message {}",
			"socketio.emit /chat ask: producer parent=socketio.event /chat message {ack_id=3 event=ask nsp=/chat result=ok sid=s1 socket_id=c1}",
			"socketio.emit /chat ask: producer parent=socketio.event /chat message Error(ask: socketio: ack timeout) {ack_id=4 error=ask: socketio: ack timeout event=ask nsp=/chat result=timeout sid=s1 socket_id=c1}",
			"socketio.adapter.publish /chat: producer parent=socketio.broadcast /chat news {bytes=40 kind=broadcast nsp=/chat}",
			"socketio.broadcast /chat news: producer parent=socketio.event /chat message {event=news except.count=1 local=false nsp=/chat published=true recipients=2 rooms.count=2}",
			"socketio.broadcast /chat news: producer parent=socketio.event /chat message Error(socketio: write buffer full) {error=socketio: write buffer full event=news except.count=0 local=true nsp=/chat published=false recipients=1 rooms.count=0}",
			"socketio.event /chat message: consumer" + linked + "{event=message handler_found=true nsp=/chat result=ok sid=s1 socket_id=c1}",
		}},
		"adapter": {func(f *fixture, ctx context.Context) {
			// The caller has a span, which a received message does not belong to.
			ctx, app := f.provider.Tracer("app").Start(ctx, "app.subscriber")
			f.publish(ctx, socketio.AdapterMessage{Namespace: "/chat", Kind: socketio.AdapterMessageRequest}, errors.New("broker"))
			f.receive(ctx, socketio.AdapterMessage{Namespace: "/chat", Kind: socketio.AdapterMessageBroadcast, Bytes: 40}, errors.New("bad message"), nil)
			app.End()
		}, []string{
			"socketio.adapter.publish /chat: producer parent=app.subscriber Error(broker) {bytes=0 error=broker kind=request nsp=/chat}",
			"socketio.adapter.receive /chat: consumer parent=none Error(bad message) {bytes=40 error=bad message kind=broadcast nsp=/chat}",
			"app.subscriber: internal parent=none {}",
		}},
		"hostile strings": {func(f *fixture, ctx context.Context) {
			var none *nilError
			f.event(ctx, socketio.EventInfo{Socket: chat, Event: "\xff" + strings.Repeat("é", 1000)}, socketio.EventResult{Result: socketio.EventResultError, Err: none}, nil)
		}, []string{
			"socketio.event /chat \uFFFD" + strings.Repeat("é", 511) + ": consumer" + linked + "Error(error whose Error method panics) {error=error whose Error method panics event=\uFFFD" + strings.Repeat("é", 511) + " handler_found=false nsp=/chat result=error sid=s1 socket_id=c1}",
		}},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			ctx := f.session(onPolling)
			if trace.SpanContextFromContext(ctx).IsValid() {
				t.Error("the context of the session has a current span")
			}
			tt.run(f, ctx)
			compare(t, f.ended(), append(tt.want,
				"engineio.handshake: server parent="+parentSpan+" {http.request.method=GET remote_addr=192.0.2.1:9 result=ok sid=s1 transport=polling}"))
			handshake := f.spans.Ended()[0]
			if got := handshake.SpanContext().TraceID().String(); got != parentTrace {
				t.Errorf("trace of the handshake %s", got)
			}
			for _, s := range f.spans.Ended()[1:] {
				if len(s.Links()) > 0 && (s.SpanContext().TraceID() == handshake.SpanContext().TraceID() || s.Links()[0].SpanContext.TraceID() != handshake.SpanContext().TraceID()) {
					t.Errorf("%s: trace %s, link %s", s.Name(), s.SpanContext().TraceID(), s.Links()[0].SpanContext.TraceID())
				}
			}
		})
	}
}

type nilError struct{ text string }

func (e *nilError) Error() string {
	if e == nil {
		panic("nil receiver")
	}
	return e.text
}

// TestSpanEndsItsOwn has a second observer whose spans are current when the terminal hooks run,
// and an operation that is not sampled inside one that is.
func TestSpanEndsItsOwn(t *testing.T) {
	f := newFixture(t)
	ctx := f.socket.EventStart(f.session(onPolling), socketio.EventInfo{Socket: chat, Event: "message"})
	ctx, app := f.provider.Tracer("app").Start(ctx, "app.hook")
	f.socket.EventEnd(ctx, socketio.EventInfo{Socket: chat, Event: "message"}, socketio.EventResult{Result: socketio.EventResultOK})
	if ended := f.spans.Ended(); len(ended) != 2 || ended[1].Name() != "socketio.event /chat message" {
		t.Errorf("the terminal hook did not end the span of its start: %v", ended)
	}
	app.End()

	spans := tracetest.NewSpanRecorder()
	_, h := otelsocketio.NewHooks(otelsocketio.WithoutMetrics(), otelsocketio.WithTracerProvider(sdktrace.NewTracerProvider(
		sdktrace.WithSpanProcessor(spans), sdktrace.WithSampler(noEmits{}))))
	e := socketio.EventInfo{Socket: chat, Event: "message"}
	ctx = h.EventStart(context.Background(), e)
	emit := socketio.EmitInfo{Socket: chat, Event: "ask"}
	h.EmitEnd(h.EmitStart(ctx, emit), emit, nil, 0)
	if n := len(spans.Ended()); n != 0 {
		t.Errorf("the end of an emit without a span ended %d spans", n)
	}
	h.EventEnd(ctx, e, socketio.EventResult{Result: socketio.EventResultOK})
	if n := len(spans.Ended()); n != 1 {
		t.Errorf("%d spans ended, want that of the event", n)
	}
}

type noEmits struct{}

func (noEmits) ShouldSample(p sdktrace.SamplingParameters) sdktrace.SamplingResult {
	if strings.HasPrefix(p.Name, "socketio.emit ") {
		return sdktrace.SamplingResult{Decision: sdktrace.Drop}
	}
	return sdktrace.SamplingResult{Decision: sdktrace.RecordAndSample}
}

func (noEmits) Description() string { return "noEmits" }

// scenario fires every hook that has an instrument and ends all that it opens.
func scenario(f *fixture) {
	ctx := f.session(onPolling)
	f.engine.PacketRead(ctx, onPolling, engineio.PacketInfo{Type: packet.MESSAGE, Bytes: 5})
	f.engine.PacketRead(ctx, onPolling, engineio.PacketInfo{Type: packet.MESSAGE, Bytes: 7})
	f.engine.PacketWrite(ctx, onPolling, engineio.PacketInfo{Type: packet.PING})
	f.engine.PongReceived(ctx, onPolling, 4*time.Millisecond)
	f.upgrade(ctx, onPolling, nil)

	f.connect(ctx, chat, nil)
	f.event(ctx, socketio.EventInfo{Socket: chat, Event: "message", HandlerFound: true},
		socketio.EventResult{Result: socketio.EventResultOK, Duration: 5 * time.Millisecond}, func(ctx context.Context) {
			f.emit(ctx, socketio.EmitInfo{Socket: chat, Event: "ask", AckID: 1}, nil)
			f.broadcast(ctx, socketio.BroadcastInfo{Namespace: "/chat", Event: "news"}, socketio.BroadcastResult{LocalRecipients: 2}, nil, func(ctx context.Context) {
				f.publish(ctx, socketio.AdapterMessage{Namespace: "/chat", Kind: socketio.AdapterMessageBroadcast, Bytes: 40}, nil)
				f.socket.MessageQueued(ctx, socketio.EmitInfo{Socket: chat, Event: "news"})
				f.socket.MessageQueued(ctx, socketio.EmitInfo{Socket: chat, Event: "news"})
			})
		})
	f.socket.WriteBufferFull(ctx, chat)
	f.socket.Disconnect(ctx, chat, "write buffer full", 2*time.Second)
	f.engine.SessionClose(ctx, onWebsocket, engineio.CloseForced, nil, 3*time.Second)
}

func TestInstruments(t *testing.T) {
	f := newFixture(t)
	scenario(f)
	compare(t, f.series(), []string{
		"counter engineio.handshakes {result=ok transport=polling} 1",
		"histogram engineio.handshake.duration s {result=ok transport=polling} 1/0.002",
		"updown engineio.sessions {transport=polling} 0",
		"updown engineio.sessions {transport=websocket} 0",
		"histogram engineio.session.duration s {reason=forced close transport=websocket} 1/3.000",
		"counter engineio.upgrades {from=polling result=ok to=websocket} 1",
		"counter engineio.packets {direction=in transport=polling type=message} 2",
		"counter engineio.packets {direction=out transport=polling type=ping} 1",
		"histogram engineio.packet.size By {direction=in transport=polling} 2/12",
		"histogram engineio.packet.size By {direction=out transport=polling} 1/0",
		"histogram engineio.ping.rtt s {transport=polling} 1/0.004",
		"updown socketio.sockets {nsp=/chat} 0",
		"counter socketio.connects {nsp=/chat result=ok} 1",
		"histogram socketio.socket.duration s {nsp=/chat reason=write buffer full} 1/2.000",
		"counter socketio.events.received {event=message nsp=/chat result=ok} 1",
		"histogram socketio.event.duration s {event=message nsp=/chat} 1/0.005",
		"counter socketio.events.sent {event=ask nsp=/chat} 1",
		"counter socketio.events.sent {event=news nsp=/chat} 2",
		"updown socketio.acks.pending {nsp=/chat} 0",
		"histogram socketio.ack.rtt s {event=ask nsp=/chat result=ok} 1/0.003",
		"counter socketio.broadcasts {local=false nsp=/chat} 1",
		"histogram socketio.broadcast.recipients {socket} {nsp=/chat} 1/2",
		"counter socketio.write_buffer.overflows {nsp=/chat} 1",
		"counter socketio.adapter.messages {direction=out kind=broadcast nsp=/chat result=ok} 1",
		"histogram socketio.adapter.message.size By {direction=out nsp=/chat} 1/40",
	})
}

// TestInstrumentsOfFailures has the ends that must not move a gauge, and the results that the
// bridge derives from an error.
func TestInstrumentsOfFailures(t *testing.T) {
	f := newFixture(t)
	ctx := f.session(onPolling)
	f.upgrade(ctx, onPolling, errors.New("probe"))
	f.connect(ctx, chat, errors.New("denied"))
	for _, err := range []error{
		socketio.ErrAckTimeout, context.DeadlineExceeded, context.Canceled, socketio.ErrTooManyPendingAcks,
		errors.Join(context.Canceled, socketio.ErrSocketClosed),
	} {
		f.emit(ctx, socketio.EmitInfo{Socket: chat, Event: "ask"}, err)
	}
	// The end of a handshake can come after that of its request, with a context that is done.
	done, cancel := context.WithCancel(context.Background())
	cancel()
	f.handshake(done, httptest.NewRequest(http.MethodGet, "/", nil), engineio.SessionInfo{}, engineio.HandshakeResultChecker, errors.New("no"))
	f.receive(ctx, socketio.AdapterMessage{Namespace: "/chat", Kind: socketio.AdapterMessageRequest, Bytes: 9}, errors.New("bad"), nil)
	f.socket.WriteBufferFull(ctx, socketio.SocketInfo{SID: "s1"})
	compare(t, f.series(), []string{
		"counter engineio.handshakes {result=ok transport=polling} 1",
		"counter engineio.handshakes {result=checker transport=_unknown} 1",
		"histogram engineio.handshake.duration s {result=ok transport=polling} 1/0.002",
		"histogram engineio.handshake.duration s {result=checker transport=_unknown} 1/0.002",
		"updown engineio.sessions {transport=polling} 1",
		"counter engineio.upgrades {from=polling result=error to=websocket} 1",
		"counter socketio.connects {nsp=/chat result=error} 1",
		"counter socketio.events.sent {event=ask nsp=/chat} 5",
		"updown socketio.acks.pending {nsp=/chat} 0",
		"histogram socketio.ack.rtt s {event=ask nsp=/chat result=timeout} 2/0.006",
		"histogram socketio.ack.rtt s {event=ask nsp=/chat result=canceled} 1/0.003",
		"histogram socketio.ack.rtt s {event=ask nsp=/chat result=closed} 1/0.003",
		"histogram socketio.ack.rtt s {event=ask nsp=/chat result=error} 1/0.003",
		"counter socketio.write_buffer.overflows {nsp=_unknown} 1",
		"counter socketio.adapter.messages {direction=in kind=request nsp=/chat result=error} 1",
		"histogram socketio.adapter.message.size By {direction=in nsp=/chat} 1/9",
	})
}

// TestCloseReasons: a reason of the library is an attribute of the metrics, that of an application
// is not.
func TestCloseReasons(t *testing.T) {
	reasons := []string{
		socketio.DisconnectReasonTransportClose, socketio.DisconnectReasonTransportError, socketio.DisconnectReasonPingTimeout,
		socketio.DisconnectReasonParseError, socketio.DisconnectReasonShutdown, socketio.DisconnectReasonClientDisconnect,
		socketio.DisconnectReasonServerDisconnect, socketio.DisconnectReasonConnectTimeout, socketio.DisconnectReasonWriteBufferFull,
		socketio.DisconnectReasonHandlerQueueFull, string(engineio.CloseForced),
	}
	f := newFixture(t)
	want := []string{
		"updown socketio.sockets {nsp=/chat} -12", "updown engineio.sessions {transport=polling} -12",
		"histogram socketio.socket.duration s {nsp=/chat reason=_unknown} 1/1.000",
		"histogram engineio.session.duration s {reason=_unknown transport=polling} 1/1.000",
	}
	for _, reason := range append(reasons, "of the application") {
		f.socket.Disconnect(context.Background(), chat, reason, time.Second)
		f.engine.SessionClose(context.Background(), onPolling, engineio.CloseReason(reason), nil, time.Second)
	}
	for _, reason := range reasons {
		want = append(want,
			"histogram socketio.socket.duration s {nsp=/chat reason="+reason+"} 1/1.000",
			"histogram engineio.session.duration s {reason="+reason+" transport=polling} 1/1.000")
	}
	compare(t, f.series(), want)
}

// TestBuckets: the bounds fit the unit and the use of each histogram.
func TestBuckets(t *testing.T) {
	f := newFixture(t)
	scenario(f)
	var data metricdata.ResourceMetrics
	if err := f.reader.Collect(context.Background(), &data); err != nil {
		t.Fatal(err)
	}
	const (
		seconds   = "[0.0001 0.001 0.005 0.01 0.025 0.05 0.1 0.25 0.5 1 2.5 5 10 30]"
		lifetimes = "[1 5 15 60 300 900 3600 14400 43200 86400]"
		sizes     = "[16 64 256 1024 4096 16384 65536 262144 1048576]"
	)
	want := map[string]string{
		"engineio.handshake.duration": seconds, "engineio.ping.rtt": seconds, "socketio.event.duration": seconds, "socketio.ack.rtt": seconds,
		"engineio.session.duration": lifetimes, "socketio.socket.duration": lifetimes,
		"engineio.packet.size": sizes, "socketio.adapter.message.size": sizes,
		"socketio.broadcast.recipients": "[0 1 5 10 50 100 500 1000 5000 10000 50000]",
	}
	for _, sm := range data.ScopeMetrics {
		for _, m := range sm.Metrics {
			var bounds []float64
			switch d := m.Data.(type) {
			case metricdata.Histogram[int64]:
				bounds = d.DataPoints[0].Bounds
			case metricdata.Histogram[float64]:
				bounds = d.DataPoints[0].Bounds
			default:
				continue
			}
			var text []string
			for _, b := range bounds {
				text = append(text, strconv.FormatFloat(b, 'f', -1, 64))
			}
			if got := "[" + strings.Join(text, " ") + "]"; got != want[m.Name] {
				t.Errorf("%s has the bounds %s, want %s", m.Name, got, want[m.Name])
			}
			delete(want, m.Name)
		}
	}
	if len(want) != 0 {
		t.Errorf("no data of %v", want)
	}
}

// TestGlobalProviders: without options the bridge uses the providers and the propagator that the
// application registered.
func TestGlobalProviders(t *testing.T) {
	tracers, meters, propagators := otel.GetTracerProvider(), otel.GetMeterProvider(), otel.GetTextMapPropagator()
	defer func() {
		otel.SetTracerProvider(tracers)
		otel.SetMeterProvider(meters)
		otel.SetTextMapPropagator(propagators)
	}()
	f := newFixture(t)
	f.reader = sdkmetric.NewManualReader() // that of the fixture has a provider
	otel.SetTracerProvider(f.provider)
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(f.reader)))
	otel.SetTextMapPropagator(ownHeader{})
	f.engine, f.socket = otelsocketio.NewHooks()
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.Header.Set("Own", traceparent)
	f.handshake(r.Context(), r, onPolling, engineio.HandshakeResultOK, nil)
	spans := f.spans.Ended()
	if len(spans) != 1 || spans[0].Parent().SpanID().String() != parentSpan {
		t.Errorf("spans %v, want a handshake with the parent %s", f.ended(), parentSpan)
	}
	if got := f.series(); len(got) != 2 {
		t.Errorf("metrics %v, want the two of a handshake", got)
	}
}

// ownHeader is the W3C propagator with a header of its own.
type ownHeader struct{ propagation.TraceContext }

func (ownHeader) Extract(ctx context.Context, c propagation.TextMapCarrier) context.Context {
	return propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": c.Get("Own")})
}

// TestSpanTextBounded has names and errors that a client can choose. OTLP takes valid UTF-8 only.
func TestSpanTextBounded(t *testing.T) {
	for name, s := range map[string]string{
		"long":    "/" + strings.Repeat("é", 1024),
		"invalid": "/\xff",
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			ctx := f.session(onPolling)
			socket, err := socketio.SocketInfo{SID: "s1", SocketID: "c1", Namespace: s}, errors.New(s)
			f.connect(ctx, socket, err)
			f.event(ctx, socketio.EventInfo{Socket: socket, Event: s}, socketio.EventResult{Result: socketio.EventResultError, Err: err}, nil)
			f.emit(ctx, socketio.EmitInfo{Socket: socket, Event: s}, err)
			f.broadcast(ctx, socketio.BroadcastInfo{Namespace: s, Event: s}, socketio.BroadcastResult{}, err, nil)
			f.publish(ctx, socketio.AdapterMessage{Namespace: s}, err)
			f.receive(ctx, socketio.AdapterMessage{Namespace: s}, err, nil)
			if n := len(f.ended()); n != 7 {
				t.Fatalf("%d spans, want 7", n)
			}
			for _, span := range f.spans.Ended()[1:] {
				operation := strings.Fields(span.Name())[0]
				check := func(what, got string, limit int) {
					if !utf8.ValidString(got) || len(got) > limit || !strings.Contains(got, "/") {
						t.Errorf("%s of %s has %d bytes: %.40q", what, operation, len(got), got)
					}
				}
				check("name", span.Name(), 2200) // the operation, a namespace and an event
				check("status", span.Status().Description, 1024)
				for _, kv := range span.Attributes() {
					if key := string(kv.Key); key == "nsp" || key == "event" || key == "error" {
						check(key, kv.Value.AsString(), 1024)
					}
				}
			}
		})
	}
}

// TestLinkToOwnHandshake: another observer can have made its span the current one of the handshake.
func TestLinkToOwnHandshake(t *testing.T) {
	f := newFixture(t)
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	ctx, other := f.provider.Tracer("other").Start(f.engine.HandshakeStart(r.Context(), r), "other")
	f.engine.HandshakeEnd(ctx, onPolling, engineio.HandshakeResult{Result: engineio.HandshakeResultOK})
	other.End()
	f.connect(f.engine.SessionOpen(ctx, onPolling), chat, nil)
	got := f.ended()
	if line := got[len(got)-1]; !strings.HasPrefix(line, "socketio.connect /chat: server parent=none link=engineio.handshake ") {
		t.Errorf("%s, want a link to the handshake", line)
	}
}

// TestMetricAttributesBounded has clients that choose event names and namespaces, and an
// application that builds event names and close reasons from its data.
func TestMetricAttributesBounded(t *testing.T) {
	const secret = "chosen-"
	run := func(f *fixture) {
		scenario(f)
		for i := range 1000 {
			n := secret + strconv.Itoa(i)
			s := engineio.SessionInfo{SID: n, Transport: "polling", RemoteAddr: n}
			ctx := f.session(s)
			f.engine.SessionClose(ctx, s, engineio.CloseReason(n), errors.New(n), time.Second)
			f.connect(ctx, socketio.SocketInfo{SID: n, Namespace: "/" + n}, socketio.ErrUnknownNamespace)
			f.connect(ctx, socketio.SocketInfo{SID: n, SocketID: n, Namespace: "/chat"}, errors.New(n))
			f.event(ctx, socketio.EventInfo{Socket: chat, Event: n, AckID: uint64(i), NeedAck: true},
				socketio.EventResult{Result: socketio.EventResultNoHandler, Err: errors.New(n)}, nil)
			f.emit(ctx, socketio.EmitInfo{Socket: chat, Event: "sent-" + n, AckID: uint64(i)}, errors.New(n))
			f.socket.Disconnect(ctx, chat, n, time.Second)
		}
		f.socket.MessageQueued(context.Background(), socketio.EmitInfo{Socket: chat, Event: strings.Repeat("x", 257)})
	}
	allowed := map[string]bool{}
	for _, k := range strings.Fields("transport result reason from to direction type nsp event local kind") {
		allowed[k] = true
	}
	for name, tt := range map[string]struct {
		opts []otelsocketio.Option
		sent int      // names that the application made up
		own  []string // events of the scenario that keep their names
	}{
		"registered":       {nil, 198, []string{"message", "ask", "news"}}, // with ask and news 200
		"allow list":       {[]otelsocketio.Option{otelsocketio.WithEventAllowList("ask"), otelsocketio.WithEventAllowList("message")}, 0, []string{"ask", "message"}},
		"empty allow list": {[]otelsocketio.Option{otelsocketio.WithEventAllowList()}, 0, nil},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t, tt.opts...)
			run(f)
			sent, own := map[string]bool{}, map[string]bool{}
			for _, p := range f.points() {
				for _, kv := range p.attrs {
					key, value := string(kv.Key), kv.Value.String()
					if !allowed[key] {
						t.Errorf("%s has the attribute %s", p.name, key)
					}
					switch {
					case strings.HasPrefix(value, "sent-"):
						sent[value] = true
					case strings.Contains(value, secret) || len(value) > 50:
						t.Errorf("%s has %s=%s", p.name, key, value)
					case key == "event" && value != "_unknown":
						own[value] = true
					}
				}
			}
			if len(sent) != tt.sent {
				t.Errorf("%d names of sent events, want %d", len(sent), tt.sent)
			}
			for _, e := range tt.own {
				if !own[e] {
					t.Errorf("no event %s", e)
				}
			}
			if len(own) != len(tt.own) {
				t.Errorf("events %v, want %v", own, tt.own)
			}
		})
	}
}

func TestWithout(t *testing.T) {
	t.Run("traces", func(t *testing.T) {
		f := newFixture(t, otelsocketio.WithoutTraces())
		if f.engine.HandshakeStart != nil || f.socket.EventStart != nil {
			t.Error("start hooks of spans")
		}
		ctx, app := f.provider.Tracer("app").Start(context.Background(), "app")
		if got := f.engine.SessionOpen(ctx, onPolling); got != ctx {
			t.Error("the context of the session changed")
		}
		emit := socketio.EmitInfo{Socket: chat, Event: "ask"}
		f.socket.EmitEnd(f.socket.EmitStart(ctx, emit), emit, nil, 0)
		f.socket.EventEnd(ctx, socketio.EventInfo{Socket: chat}, socketio.EventResult{Result: socketio.EventResultOK})
		if len(f.spans.Started()) != 1 || len(f.spans.Ended()) != 0 {
			t.Errorf("%d spans started, %d ended", len(f.spans.Started()), len(f.spans.Ended()))
		}
		app.End()
		if len(f.series()) == 0 {
			t.Error("no metrics")
		}
	})
	t.Run("metrics", func(t *testing.T) {
		f := newFixture(t, otelsocketio.WithoutMetrics())
		// A hook for packets would make the server call the payload redactor.
		if f.engine.PacketRead != nil || f.engine.PacketWrite != nil || f.socket.MessageQueued != nil {
			t.Error("hooks of instruments")
		}
		ctx := f.session(onPolling)
		f.upgrade(ctx, onPolling, nil)
		f.connect(ctx, chat, nil)
		f.event(ctx, socketio.EventInfo{Socket: chat}, socketio.EventResult{Result: socketio.EventResultOK}, nil)
		f.broadcast(ctx, socketio.BroadcastInfo{}, socketio.BroadcastResult{}, nil, nil)
		f.receive(ctx, socketio.AdapterMessage{}, nil, nil)
		emit := socketio.EmitInfo{Socket: chat, Event: "ask"}
		f.socket.EmitEnd(f.socket.EmitStart(ctx, emit), emit, nil, 0)
		if n := len(f.ended()); n != 7 {
			t.Errorf("%d spans, want 7", n)
		}
		if got := f.series(); len(got) != 0 {
			t.Errorf("metrics %v", got)
		}
	})
}

// noopEvent returns what the server calls of the bridge for one event with an acknowledgement and
// one emit, when the providers are no-ops.
func noopEvent() func() {
	engine, socket := otelsocketio.NewHooks(
		otelsocketio.WithTracerProvider(tracenoop.NewTracerProvider()), otelsocketio.WithMeterProvider(metricnoop.NewMeterProvider()))
	ctx := engine.SessionOpen(context.Background(), onWebsocket)
	e := socketio.EventInfo{Socket: chat, Event: "message", HandlerFound: true, NeedAck: true, AckID: 5}
	r := socketio.EventResult{Result: socketio.EventResultOK, AckQueued: true}
	p := engineio.PacketInfo{Type: packet.MESSAGE, Bytes: 20}
	return func() {
		engine.PacketRead(ctx, onWebsocket, p)
		socket.EventEnd(socket.EventStart(ctx, e), e, r)
		socket.MessageQueued(ctx, socketio.EmitInfo{Socket: chat, Event: "message"})
		engine.PacketWrite(ctx, onWebsocket, p)
	}
}

// TestNoopAllocations bounds what the bridge costs an event when the providers are no-ops: the
// 4 allocations that docs/ROADMAP.md 2.4 allows.
func TestNoopAllocations(t *testing.T) {
	if allocs := testing.AllocsPerRun(100, noopEvent()); allocs > 4 {
		t.Errorf("%v allocations for an event, want at most 4", allocs)
	}
}
