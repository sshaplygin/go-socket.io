package otelsocketio

import (
	"cmp"
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
)

// The bucket boundaries, which a view of the application can replace. Those of the SDK are for
// milliseconds.
var (
	seconds    = []float64{0.0001, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}
	lifetimes  = []float64{1, 5, 15, 60, 300, 900, 3600, 4 * 3600, 12 * 3600, 24 * 3600}
	sizes      = []float64{16, 64, 256, 1 << 10, 4 << 10, 16 << 10, 64 << 10, 256 << 10, 1 << 20}
	recipients = []float64{0, 1, 5, 10, 50, 100, 500, 1000, 5000, 10000, 50000}
)

// instruments are the metrics of a bridge. The methods of a nil *instruments do nothing.
type instruments struct {
	handshakes, upgrades, packets, connects, received, sent, broadcasts, overflows, adapterMessages metric.Int64Counter

	sessions, sockets, acksPending metric.Int64UpDownCounter

	handshakeTime, sessionTime, rtt, socketTime, eventTime, ackRTT metric.Float64Histogram

	packetSize, broadcastRecipients, adapterSize metric.Int64Histogram
}

func newInstruments(m metric.Meter) *instruments {
	counter := func(name, description string) metric.Int64Counter {
		c, err := m.Int64Counter(name, metric.WithDescription(description))
		handle(err)
		return c
	}
	gauge := func(name, description string) metric.Int64UpDownCounter {
		c, err := m.Int64UpDownCounter(name, metric.WithDescription(description))
		handle(err)
		return c
	}
	duration := func(name, description string, bounds []float64) metric.Float64Histogram {
		h, err := m.Float64Histogram(name, metric.WithUnit("s"), metric.WithDescription(description), metric.WithExplicitBucketBoundaries(bounds...))
		handle(err)
		return h
	}
	size := func(name, unit, description string, bounds []float64) metric.Int64Histogram {
		h, err := m.Int64Histogram(name, metric.WithUnit(unit), metric.WithDescription(description), metric.WithExplicitBucketBoundaries(bounds...))
		handle(err)
		return h
	}
	return &instruments{
		handshakes:    counter("engineio.handshakes", "Handshakes that ended"),
		handshakeTime: duration("engineio.handshake.duration", "Duration of a handshake", seconds),
		sessions:      gauge("engineio.sessions", "Open sessions"),
		sessionTime:   duration("engineio.session.duration", "Time that a session was open", lifetimes),
		upgrades:      counter("engineio.upgrades", "Transport upgrades that ended"),
		packets:       counter("engineio.packets", "Packets read and written"),
		packetSize:    size("engineio.packet.size", "By", "Payload of a packet, without its type and before base64", sizes),
		rtt:           duration("engineio.ping.rtt", "Time between a PING and its PONG", seconds),

		sockets:             gauge("socketio.sockets", "Connected sockets"),
		connects:            counter("socketio.connects", "CONNECTs that were answered"),
		socketTime:          duration("socketio.socket.duration", "Time that a socket was connected", lifetimes),
		received:            counter("socketio.events.received", "Events received"),
		eventTime:           duration("socketio.event.duration", "Time from the arrival of an event to the end of its handler", seconds),
		sent:                counter("socketio.events.sent", "Events queued for a local socket"),
		acksPending:         gauge("socketio.acks.pending", "Emits that wait for their acknowledgement"),
		ackRTT:              duration("socketio.ack.rtt", "Time from an emit to the end of its wait for the acknowledgement", seconds),
		broadcasts:          counter("socketio.broadcasts", "Broadcasts"),
		broadcastRecipients: size("socketio.broadcast.recipients", "{socket}", "Local sockets that a broadcast was queued for", recipients),
		overflows:           counter("socketio.write_buffer.overflows", "Outbound queues that overflowed"),
		adapterMessages:     counter("socketio.adapter.messages", "Messages between the adapter and its broker"),
		adapterSize:         size("socketio.adapter.message.size", "By", "Size of a message between the adapter and its broker", sizes),
	}
}

func handle(err error) {
	if err != nil {
		otel.Handle(err)
	}
}

// The four functions below allocate nothing for an instrument that nobody reads.

func count(ctx context.Context, c metric.Int64Counter, attrs ...attribute.KeyValue) {
	if c.Enabled(ctx) {
		c.Add(ctx, 1, metric.WithAttributes(attrs...))
	}
}

func add(ctx context.Context, c metric.Int64UpDownCounter, n int64, attrs ...attribute.KeyValue) {
	if c.Enabled(ctx) {
		c.Add(ctx, n, metric.WithAttributes(attrs...))
	}
}

func since(ctx context.Context, h metric.Float64Histogram, d time.Duration, attrs ...attribute.KeyValue) {
	if h.Enabled(ctx) {
		h.Record(ctx, d.Seconds(), metric.WithAttributes(attrs...))
	}
}

func sized(ctx context.Context, h metric.Int64Histogram, n int, attrs ...attribute.KeyValue) {
	if h.Enabled(ctx) {
		h.Record(ctx, int64(n), metric.WithAttributes(attrs...))
	}
}

// transport returns the attribute of a transport. A handshake that named none that the server
// has comes without a name.
func transport(name string) attribute.KeyValue {
	if name == "" {
		name = unknown
	}
	return attribute.String("transport", name)
}

// nsp returns the attribute of a namespace. Clients choose the names of those that a rule of
// Server.NamespaceFunc has created, so all of one rule share its pattern. No name is that of a CONNECT
// for an unknown namespace whose answer did not fit.
func nsp(name, pattern string) attribute.KeyValue {
	return attribute.String("nsp", cmp.Or(pattern, name, unknown))
}

func nspOf(s socketio.SocketInfo) attribute.KeyValue { return nsp(s.Namespace, s.Pattern) }

func (m *instruments) handshake(ctx context.Context, s engineio.SessionInfo, r engineio.HandshakeResult) {
	if m == nil {
		return
	}
	result := attribute.String("result", r.Result)
	count(ctx, m.handshakes, transport(s.Transport), result)
	since(ctx, m.handshakeTime, r.Duration, transport(s.Transport), result)
}

func (m *instruments) session(ctx context.Context, name string, n int64) {
	if m != nil {
		add(ctx, m.sessions, n, transport(name))
	}
}

func (m *instruments) upgrade(ctx context.Context, from, to string, err error) {
	if m == nil {
		return
	}
	count(ctx, m.upgrades, attribute.String("from", from), attribute.String("to", to), attribute.String("result", engineio.UpgradeResult(err)))
	if err == nil {
		m.session(ctx, from, -1)
		m.session(ctx, to, 1)
	}
}

func (m *instruments) packet(ctx context.Context, s engineio.SessionInfo, dir engineio.Direction, p engineio.PacketInfo) {
	direction := attribute.String("direction", dir.String())
	count(ctx, m.packets, direction, attribute.String("type", p.Type.String()), transport(s.Transport))
	sized(ctx, m.packetSize, p.Bytes, direction, transport(s.Transport))
}

func (m *instruments) connect(ctx context.Context, s socketio.SocketInfo, err error) {
	if m == nil {
		return
	}
	name, result := nspOf(s), socketio.ConnectResultOK
	switch {
	case err == nil:
		add(ctx, m.sockets, 1, name)
	case errors.Is(err, socketio.ErrUnknownNamespace):
		name, result = nsp(unknown, ""), socketio.ConnectResultUnknownNamespace
	default:
		result = socketio.ConnectResultError
	}
	count(ctx, m.connects, name, attribute.String("result", result))
}

func (m *instruments) event(ctx context.Context, s socketio.SocketInfo, event string, r socketio.EventResult) {
	if m == nil {
		return
	}
	count(ctx, m.received, nspOf(s), attribute.String("event", event), attribute.String("result", r.Result))
	since(ctx, m.eventTime, r.Duration, nspOf(s), attribute.String("event", event))
}

func (m *instruments) pendingAck(ctx context.Context, s socketio.SocketInfo, n int64) {
	if m != nil {
		add(ctx, m.acksPending, n, nspOf(s))
	}
}

func (m *instruments) ack(ctx context.Context, s socketio.SocketInfo, event, result string, rtt time.Duration) {
	if m != nil {
		since(ctx, m.ackRTT, rtt, nspOf(s), attribute.String("event", event), attribute.String("result", result))
	}
}

func (m *instruments) broadcast(ctx context.Context, i socketio.BroadcastInfo, r socketio.BroadcastResult) {
	if m == nil {
		return
	}
	count(ctx, m.broadcasts, nsp(i.Namespace, i.Pattern), attribute.Bool("local", i.Local))
	sized(ctx, m.broadcastRecipients, r.LocalRecipients, nsp(i.Namespace, i.Pattern))
}

func (m *instruments) adapterMessage(ctx context.Context, dir engineio.Direction, msg socketio.AdapterMessage, err error) {
	if m == nil {
		return
	}
	result := socketio.AdapterResultOK
	if err != nil {
		result = socketio.AdapterResultError
	}
	direction := attribute.String("direction", dir.String())
	count(ctx, m.adapterMessages, nsp(msg.Namespace, msg.Pattern), direction, attribute.String("kind", msg.Kind), attribute.String("result", result))
	sized(ctx, m.adapterSize, msg.Bytes, nsp(msg.Namespace, msg.Pattern), direction)
}

// The hooks that have no span.

func (b *bridge) sessionClose(ctx context.Context, s engineio.SessionInfo, reason engineio.CloseReason, _ error, d time.Duration) {
	b.metrics.session(ctx, s.Transport, -1)
	since(ctx, b.metrics.sessionTime, d, transport(s.Transport), closeReason(string(reason)))
}

func (b *bridge) pongReceived(ctx context.Context, s engineio.SessionInfo, rtt time.Duration) {
	since(ctx, b.metrics.rtt, rtt, transport(s.Transport))
}

func (b *bridge) disconnect(ctx context.Context, s socketio.SocketInfo, reason string, d time.Duration) {
	add(ctx, b.metrics.sockets, -1, nspOf(s))
	since(ctx, b.metrics.socketTime, d, nspOf(s), closeReason(reason))
}

func (b *bridge) messageQueued(ctx context.Context, e socketio.EmitInfo) {
	count(ctx, b.metrics.sent, nspOf(e.Socket), attribute.String("event", b.sentEvent(e.Event)))
}

func (b *bridge) writeBufferFull(ctx context.Context, s socketio.SocketInfo) {
	count(ctx, b.metrics.overflows, nspOf(s))
}

// closeReason returns the attribute of the reason of a session or a socket. An application can
// close a session with a reason of its own, which can hold anything.
func closeReason(reason string) attribute.KeyValue {
	switch reason {
	case socketio.DisconnectReasonTransportClose, socketio.DisconnectReasonTransportError,
		socketio.DisconnectReasonPingTimeout, socketio.DisconnectReasonParseError,
		socketio.DisconnectReasonShutdown, socketio.DisconnectReasonClientDisconnect,
		socketio.DisconnectReasonServerDisconnect, socketio.DisconnectReasonConnectTimeout,
		socketio.DisconnectReasonWriteBufferFull, socketio.DisconnectReasonHandlerQueueFull,
		string(engineio.CloseForced): // of a session only
	default:
		reason = unknown
	}
	return attribute.String("reason", reason)
}
