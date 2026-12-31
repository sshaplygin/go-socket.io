package otelsocketio

import (
	"context"
	"log/slog"

	"go.opentelemetry.io/otel/trace"
)

// NewSlogHandler returns a handler that passes each record to next, with the attributes
// trace_id and span_id of the span in the context of the record. A record of a session that
// belongs to no span, that of its end for example, gets the IDs of the handshake. A record
// without either is passed on as it is.
//
// The two attributes stay outside the groups of WithGroup. A level, the attributes, the groups
// and the output are those of next. The handler is for the logger of a server, and for that of the
// application; it does not change the default logger.
func NewSlogHandler(next slog.Handler) slog.Handler { return &slogHandler{base: next, next: next} }

type slogHandler struct {
	base   slog.Handler                      // the handler before its first group
	groups []func(slog.Handler) slog.Handler // the calls of WithGroup and WithAttrs from then on
	next   slog.Handler                      // base after these calls
}

func (h *slogHandler) Enabled(ctx context.Context, l slog.Level) bool { return h.next.Enabled(ctx, l) }

func (h *slogHandler) Handle(ctx context.Context, r slog.Record) error {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		sc = handshakeOf(ctx).span
	}
	if !sc.IsValid() {
		return h.next.Handle(ctx, r)
	}
	ids := []slog.Attr{slog.String("trace_id", sc.TraceID().String()), slog.String("span_id", sc.SpanID().String())}
	if len(h.groups) == 0 {
		r = r.Clone()
		r.AddAttrs(ids...)
		return h.next.Handle(ctx, r)
	}
	next := h.base.WithAttrs(ids)
	for _, group := range h.groups {
		next = group(next)
	}
	return next.Handle(ctx, r)
}

func (h *slogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(h.groups) == 0 {
		return NewSlogHandler(h.next.WithAttrs(attrs))
	}
	return h.with(func(next slog.Handler) slog.Handler { return next.WithAttrs(attrs) })
}

func (h *slogHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	return h.with(func(next slog.Handler) slog.Handler { return next.WithGroup(name) })
}

func (h *slogHandler) with(f func(slog.Handler) slog.Handler) slog.Handler {
	return &slogHandler{base: h.base, groups: append(h.groups[:len(h.groups):len(h.groups)], f), next: f(h.next)}
}
