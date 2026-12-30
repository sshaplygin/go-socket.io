package otelsocketio_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"testing/slogtest"

	"go.opentelemetry.io/otel/trace"

	otelsocketio "github.com/sshaplygin/go-socket.io/v2/contrib/otel/v2"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

func records(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for line := range strings.Lines(buf.String()) {
		var r map[string]any
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatal(err)
		}
		out = append(out, r)
	}
	return out
}

func TestSlogHandlerAddsTraceID(t *testing.T) {
	f := newFixture(t)
	session := f.session(onPolling)
	ctx, span := f.provider.Tracer("app").Start(session, "app")
	defer span.End()
	handshake := f.spans.Ended()[0].SpanContext()
	for name, tt := range map[string]struct {
		ctx  context.Context
		want trace.SpanContext
	}{
		"span":    {ctx, span.SpanContext()},
		"session": {session, handshake},
		"neither": {context.Background(), trace.SpanContext{}},
	} {
		t.Run(name, func(t *testing.T) {
			before := slog.Default()
			var buf bytes.Buffer
			log := logger.Wrap(slog.New(otelsocketio.NewSlogHandler(slog.NewJSONHandler(&buf, nil))))
			log.InfoContext(tt.ctx, "engineio: plain", "k", 1)
			log.With("a", 1).WithGroup("g").With("b", 2).InfoContext(tt.ctx, "engineio: grouped", "k", 3)
			log.DebugContext(tt.ctx, "engineio: below the level of the handler")
			got := records(t, &buf)
			if len(got) != 2 {
				t.Fatalf("%d records, want 2", len(got))
			}
			for _, r := range got {
				var id, span any
				if tt.want.IsValid() {
					id, span = tt.want.TraceID().String(), tt.want.SpanID().String()
				}
				if r["trace_id"] != id || r["span_id"] != span {
					t.Errorf("trace_id %v, span_id %v in %v, want %v, %v", r["trace_id"], r["span_id"], r, id, span)
				}
			}
			if g, _ := got[1]["g"].(map[string]any); got[0]["k"] != 1.0 || got[1]["a"] != 1.0 || len(g) != 2 || g["b"] != 2.0 || g["k"] != 3.0 {
				t.Errorf("attributes and groups: %v", got)
			}
			if slog.Default() != before {
				t.Error("the default logger changed")
			}
		})
	}
}

// TestSlogHandlerKeepsRecord has two handlers for one record, as a fan-out calls them: what one
// adds must not reach the other.
func TestSlogHandlerKeepsRecord(t *testing.T) {
	f := newFixture(t)
	ctx := f.session(onPolling)
	var first, second bytes.Buffer
	r := slog.Record{Message: "engineio: test"}
	for i := range 6 { // beyond the attributes that a record holds without a slice
		r.AddAttrs(slog.Int(string(rune('a'+i)), i))
	}
	for _, buf := range []*bytes.Buffer{&first, &second} {
		if err := otelsocketio.NewSlogHandler(slog.NewJSONHandler(buf, nil)).Handle(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	if n := strings.Count(second.String(), "trace_id"); n != 1 || r.NumAttrs() != 6 {
		t.Errorf("trace_id %d times, %d attributes of the record", n, r.NumAttrs())
	}
}

func TestSlogHandlerConforms(t *testing.T) {
	f := newFixture(t)
	ctx := f.session(onPolling)
	for name, ctx := range map[string]context.Context{"without a trace": context.Background(), "in a session": ctx} {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			h := withContext{otelsocketio.NewSlogHandler(slog.NewJSONHandler(&buf, nil)), ctx}
			if err := slogtest.TestHandler(h, func() []map[string]any { return records(t, &buf) }); err != nil {
				t.Error(err)
			}
		})
	}
}

// withContext gives every record ctx, because slogtest logs without one.
type withContext struct {
	slog.Handler
	ctx context.Context
}

func (h withContext) Handle(_ context.Context, r slog.Record) error {
	return h.Handler.Handle(h.ctx, r)
}
func (h withContext) WithAttrs(a []slog.Attr) slog.Handler {
	return withContext{h.Handler.WithAttrs(a), h.ctx}
}
func (h withContext) WithGroup(name string) slog.Handler {
	return withContext{h.Handler.WithGroup(name), h.ctx}
}
