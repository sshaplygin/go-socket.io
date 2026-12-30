// Package otelsocketio reports the traces and metrics of a go-socket.io v2 server to
// OpenTelemetry. NewHooks returns the observer hooks for engineio.Options.Hooks and
// socketio.Options.Hooks; NewSlogHandler adds the IDs of the trace to the log records.
//
// docs/OBSERVABILITY.md of the repository lists the spans and instruments. In short: a
// handshake is a child of the span or traceparent of its request. A session outlives its
// handshake, so a connect, an event and an upgrade each start a trace of their own, with a link
// to the handshake. What an event handler does with its ctx, a broadcast for example, is a child
// of the span of the event.
package otelsocketio

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"unicode/utf8"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
)

const scope = "github.com/sshaplygin/go-socket.io/v2/contrib/otel/v2"

type config struct {
	tracers     trace.TracerProvider
	meters      metric.MeterProvider
	propagators propagation.TextMapPropagator
	noTraces    bool
	noMetrics   bool
	events      map[string]bool // nil without WithEventAllowList
}

// Option configures NewHooks.
type Option func(*config)

// WithTracerProvider selects the provider of the spans; the default is
// otel.GetTracerProvider at the time of NewHooks. The application owns the provider and shuts
// it down.
func WithTracerProvider(p trace.TracerProvider) Option { return func(c *config) { c.tracers = p } }

// WithMeterProvider selects the provider of the instruments; the default is
// otel.GetMeterProvider at the time of NewHooks. The application owns the provider and shuts it
// down.
func WithMeterProvider(p metric.MeterProvider) Option { return func(c *config) { c.meters = p } }

// WithPropagators selects how the parent of a handshake is read from the headers of its
// request, when the context of the request has no span; the default is
// otel.GetTextMapPropagator at the time of NewHooks. A client chooses these headers. A
// propagator without fields, as propagation.NewCompositeTextMapPropagator returns without
// arguments, ignores them.
func WithPropagators(p propagation.TextMapPropagator) Option {
	return func(c *config) { c.propagators = p }
}

// WithoutTraces turns the spans off.
func WithoutTraces() Option { return func(c *config) { c.noTraces = true } }

// WithoutMetrics turns the instruments off.
func WithoutMetrics() Option { return func(c *config) { c.noMetrics = true } }

// WithEventAllowList names the events that the attribute event of a metric can have; every
// other event is counted as "_unknown". The option can be given more than once, and without
// names it leaves "_unknown" only.
//
// Without it a received event has its name when a handler is registered for it, and a sent one
// when it is among the first 200 different names of at most 256 bytes that the server sends.
func WithEventAllowList(events ...string) Option {
	return func(c *config) {
		if c.events == nil {
			c.events = make(map[string]bool, len(events))
		}
		for _, e := range events {
			c.events[e] = true
		}
	}
}

// NewHooks returns the hooks of both layers for one server. Set both: the spans of the
// Socket.IO layer link to the handshake that the Engine.IO hooks record. Observers of the
// application are added with engineio.ChainHooks and socketio.ChainHooks.
//
// The hooks are safe for concurrent use, do not write to a session and keep nothing that they
// get. An instrument that cannot be created is reported to otel.Handle.
func NewHooks(opts ...Option) (*engineio.Hooks, *socketio.Hooks) {
	var c config
	for _, o := range opts {
		o(&c)
	}
	b := &bridge{propagators: c.propagators, allowed: c.events}
	if b.propagators == nil {
		b.propagators = otel.GetTextMapPropagator()
	}
	if !c.noTraces {
		if c.tracers == nil {
			c.tracers = otel.GetTracerProvider()
		}
		b.tracer = c.tracers.Tracer(scope)
	}
	if !c.noMetrics {
		if c.meters == nil {
			c.meters = otel.GetMeterProvider()
		}
		b.metrics = newInstruments(c.meters.Meter(scope))
	}
	return b.engineHooks(), b.socketHooks()
}

type bridge struct {
	tracer      trace.Tracer // nil without traces
	propagators propagation.TextMapPropagator
	metrics     *instruments // nil without metrics

	allowed map[string]bool // the names of WithEventAllowList, nil without it
	sent    sync.Map        // the names of sent events that metrics have, without allowed
	sentLen atomic.Int64    // how many
}

func (b *bridge) engineHooks() *engineio.Hooks {
	h := &engineio.Hooks{HandshakeEnd: b.handshakeEnd, SessionOpen: b.sessionOpen, UpgradeEnd: b.upgradeEnd}
	if b.tracer != nil {
		h.HandshakeStart = b.handshakeStart
		h.UpgradeStart = b.upgradeStart
	}
	if b.metrics != nil {
		h.SessionClose = b.sessionClose
		h.PacketRead = func(ctx context.Context, s engineio.SessionInfo, p engineio.PacketInfo) {
			b.metrics.packet(ctx, s, engineio.DirectionIn, p)
		}
		h.PacketWrite = func(ctx context.Context, s engineio.SessionInfo, p engineio.PacketInfo) {
			b.metrics.packet(ctx, s, engineio.DirectionOut, p)
		}
		h.PongReceived = b.pongReceived
	}
	return h
}

func (b *bridge) socketHooks() *socketio.Hooks {
	h := &socketio.Hooks{
		ConnectEnd: b.connectEnd, EventEnd: b.eventEnd, EmitEnd: b.emitEnd, BroadcastEnd: b.broadcastEnd,
		AdapterPublishEnd: b.adapterPublishEnd, AdapterReceiveEnd: b.adapterReceiveEnd,
	}
	if b.tracer != nil {
		h.ConnectStart = b.connectStart
		h.EventStart = b.eventStart
		h.BroadcastStart = b.broadcastStart
		h.AdapterPublishStart = b.adapterPublishStart
		h.AdapterReceiveStart = b.adapterReceiveStart
	}
	if b.metrics != nil {
		h.Disconnect = b.disconnect
		h.MessageQueued = b.messageQueued
		h.WriteBufferFull = b.writeBufferFull
	}
	h.EmitStart = b.emitStart
	return h
}

// unknown is the attribute value of a metric for what a client, or an application without a
// bound, chose: an event without a handler, a namespace that does not exist, a close reason of
// the application.
const unknown = "_unknown"

// The bounds of the names of sent events, which no hook marks as registered.
const (
	maxSentEvents    = 200
	maxSentEventName = 256
)

// receivedEvent returns the attribute event of a metric for e. HandlerFound says that a handler
// is registered for the name, which the application then has chosen.
func (b *bridge) receivedEvent(e socketio.EventInfo) string {
	if b.allowed[e.Event] || b.allowed == nil && e.HandlerFound {
		return e.Event
	}
	return unknown
}

// sentEvent returns the attribute event of a metric for an event that the server sends. An
// application can build such names from its data, or pass on those of its clients.
func (b *bridge) sentEvent(name string) string {
	if b.allowed != nil {
		if b.allowed[name] {
			return name
		}
		return unknown
	}
	if _, ok := b.sent.Load(name); ok {
		return name
	}
	if len(name) > maxSentEventName || !utf8.ValidString(name) || b.sentLen.Load() >= maxSentEvents {
		return unknown
	}
	if b.sentLen.Add(1) > maxSentEvents {
		b.sentLen.Add(-1)
		return unknown
	}
	if _, known := b.sent.LoadOrStore(strings.Clone(name), nil); known {
		b.sentLen.Add(-1)
	}
	return name
}
