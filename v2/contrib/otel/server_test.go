package otelsocketio_test

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace"

	otelsocketio "github.com/sshaplygin/go-socket.io/v2/contrib/otel/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
	"github.com/sshaplygin/go-socket.io/v2/engineio/client"
	"github.com/sshaplygin/go-socket.io/v2/engineio/frame"
	"github.com/sshaplygin/go-socket.io/v2/engineio/packet"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/logger"
)

type buffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *buffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// TestHandshakeParentsUnderMiddlewareSpan opens a session of a server whose request has passed
// a middleware with a span, as that of otelhttp, and a traceparent that the middleware ignored.
func TestHandshakeParentsUnderMiddlewareSpan(t *testing.T) {
	f := newFixture(t)
	srv := engineio.NewServer(&engineio.Options{Hooks: f.engine, Logger: slog.New(slog.DiscardHandler)})
	defer func() { _ = srv.Close() }()
	var middleware trace.SpanContext
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, span := f.provider.Tracer("app").Start(r.Context(), "app.middleware")
		defer span.End()
		middleware = span.SpanContext()
		srv.ServeHTTP(w, r.WithContext(ctx))
	}))
	defer ts.Close()

	d := client.Dialer{Transports: []transport.Transport{&websocket.Transport{}}}
	conn, err := d.Dial(ts.URL+"/engine.io/", http.Header{"Traceparent": {traceparent}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := srv.Accept(); err != nil {
		t.Fatal(err)
	}
	// Accept returns after HandshakeEnd, and the middleware waits for the end of the session.
	for _, s := range f.spans.Ended() {
		if s.Name() == "engineio.handshake" {
			if s.Parent().SpanID() != middleware.SpanID() || s.SpanContext().TraceID() != middleware.TraceID() {
				t.Errorf("parent %s in trace %s, want %s in %s", s.Parent().SpanID(), s.SpanContext().TraceID(), middleware.SpanID(), middleware.TraceID())
			}
			return
		}
	}
	t.Error("no span of the handshake")
}

func write(t *testing.T, conn transport.Conn, p packet.Type, data string) {
	t.Helper()
	w, err := conn.NextWriter(frame.String, p)
	if err == nil {
		_, err = io.WriteString(w, data)
	}
	if err == nil {
		err = w.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
}

// upgrade moves the session sid to websocket: the probe, its answer and UPGRADE. It returns the
// new connection.
func upgrade(t *testing.T, tr *websocket.Transport, server, sid string) transport.Conn {
	t.Helper()
	u, err := url.Parse(server + "/engine.io/?EIO=4&sid=" + sid)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := tr.Dial(u, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	write(t, conn, packet.PING, "probe")
	_, p, r, err := conn.NextReader()
	if err != nil || p != packet.PONG {
		t.Fatalf("answer to the probe: %v %v", p, err)
	}
	_ = r.Close()
	write(t, conn, packet.UPGRADE, "")
	return conn
}

// TestEngineServer runs a session with an upgrade: every record of the server has the IDs of a
// span of the bridge, and the gauge of the sessions returns to zero.
func TestEngineServer(t *testing.T) {
	f := newFixture(t)
	upgraded, closed := make(chan error, 1), make(chan struct{})
	var out buffer
	srv := engineio.NewServer(&engineio.Options{
		Logger: slog.New(otelsocketio.NewSlogHandler(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: logger.LevelTrace}))),
		// Terminal hooks run from right to left, so those of the bridge have returned.
		Hooks: engineio.ChainHooks(&engineio.Hooks{
			UpgradeEnd:   func(_ context.Context, _ engineio.SessionInfo, _, _ string, err error) { upgraded <- err },
			SessionClose: func(context.Context, engineio.SessionInfo, engineio.CloseReason, error, time.Duration) { close(closed) },
		}, f.engine),
	})
	defer func() { _ = srv.Close() }()
	ts := httptest.NewServer(srv)
	defer ts.Close()

	req, err := http.NewRequest(http.MethodGet, ts.URL+"/engine.io/?EIO=4&transport=polling", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Traceparent", traceparent)
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	accepted, err := srv.Accept()
	if err != nil {
		t.Fatal(err)
	}
	upgrade(t, websocket.Default, ts.URL, accepted.ID())
	if err := <-upgraded; err != nil {
		t.Fatal(err)
	}
	if err := accepted.Close(); err != nil {
		t.Fatal(err)
	}
	<-closed

	var handshake, moved trace.SpanContext
	for _, s := range f.spans.Ended() {
		switch s.Name() {
		case "engineio.handshake":
			handshake = s.SpanContext()
		case "engineio.upgrade":
			moved = s.SpanContext()
			if links := s.Links(); len(links) != 1 || links[0].SpanContext.SpanID() != handshake.SpanID() {
				t.Errorf("links of the upgrade: %v", links)
			}
		}
	}
	if handshake.TraceID().String() != parentTrace || !moved.IsValid() || moved.TraceID() == handshake.TraceID() {
		t.Errorf("traces %s and %s", handshake.TraceID(), moved.TraceID())
	}
	out.mu.Lock()
	defer out.mu.Unlock()
	seen := map[string]bool{}
	for _, r := range records(t, &out.buf) {
		msg, _ := r["msg"].(string)
		seen[msg] = true
		want := handshake
		if msg == "engineio: upgrade start" || msg == "engineio: upgrade end" {
			want = moved
		}
		if r["span_id"] != want.SpanID().String() || r["trace_id"] != want.TraceID().String() {
			t.Errorf("%v, want the span %s", r, want.SpanID())
		}
	}
	for _, msg := range []string{"handshake start", "handshake end", "session open", "upgrade start", "upgrade end", "packet", "session close"} {
		if !seen["engineio: "+msg] {
			t.Errorf("no record %q", msg)
		}
	}
	for _, line := range f.series() {
		if strings.Contains(line, " engineio.sessions ") && !strings.HasSuffix(line, " 0") {
			t.Errorf("after the close %s", line)
		}
	}
}
