package otelsocketio_test

import (
	"bufio"
	"bytes"
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	otelsocketio "github.com/sshaplygin/go-socket.io/v2/contrib/otel/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
)

// memoryConn is the server side of a websocket connection in memory: the server reads the
// frames of in, and its writes are kept until one ends with answer.
type memoryConn struct {
	in     chan []byte
	rest   []byte
	out    []byte
	answer []byte
	got    chan struct{} // the server has written answer
	closed chan struct{}
}

func (c *memoryConn) Read(p []byte) (int, error) {
	if len(c.rest) == 0 {
		select {
		case c.rest = <-c.in:
		case <-c.closed:
			return 0, net.ErrClosed
		}
	}
	n := copy(p, c.rest)
	c.rest = c.rest[n:]
	return n, nil
}

func (c *memoryConn) Write(p []byte) (int, error) {
	c.out = append(c.out, p...)
	if bytes.HasSuffix(c.out, c.answer) {
		c.out = c.out[:0]
		c.got <- struct{}{}
	}
	return len(p), nil
}

func (c *memoryConn) Close() error {
	select {
	case <-c.closed:
	default:
		close(c.closed)
	}
	return nil
}
func (*memoryConn) LocalAddr() net.Addr              { return &net.TCPAddr{} }
func (*memoryConn) RemoteAddr() net.Addr             { return &net.TCPAddr{} }
func (*memoryConn) SetDeadline(time.Time) error      { return nil }
func (*memoryConn) SetReadDeadline(time.Time) error  { return nil }
func (*memoryConn) SetWriteDeadline(time.Time) error { return nil }

type hijackable struct {
	http.ResponseWriter
	conn net.Conn
}

func (h hijackable) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return h.conn, bufio.NewReadWriter(bufio.NewReader(h.conn), bufio.NewWriter(h.conn)), nil
}

// BenchmarkEventDispatchOtel handles one event of 64 characters that asks for an acknowledgement,
// from the websocket frame that the server reads to the frame of the answer, over a connection in
// memory. The logger discards every record.
//
// no-hooks is a server without the bridge. noop has the bridge with the no-op providers of
// OpenTelemetry: what the hooks themselves cost. sdk has the providers of the SDK, a tracer that
// samples every span and exports none, and a reader that collects nothing; sdk-traces and
// sdk-metrics have one of the two.
//
// noop-calls has no server: it is the time of the calls that noop adds to no-hooks. On a busy machine
// the scheduling of the goroutines that an event passes hides them in the difference of the two;
// -cpu 1 gives the times that vary least.
func BenchmarkEventDispatchOtel(b *testing.B) {
	none := func() (*engineio.Hooks, *socketio.Hooks) { return nil, nil }
	hooks := func(opts ...otelsocketio.Option) func() (*engineio.Hooks, *socketio.Hooks) {
		return func() (*engineio.Hooks, *socketio.Hooks) { return otelsocketio.NewHooks(opts...) }
	}
	tracers := otelsocketio.WithTracerProvider(sdktrace.NewTracerProvider())
	meters := otelsocketio.WithMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(sdkmetric.NewManualReader())))
	for _, bc := range []struct {
		name  string
		hooks func() (*engineio.Hooks, *socketio.Hooks)
	}{
		{"no-hooks", none},
		{"noop", hooks(otelsocketio.WithTracerProvider(tracenoop.NewTracerProvider()), otelsocketio.WithMeterProvider(metricnoop.NewMeterProvider()))},
		{"sdk", hooks(tracers, meters)},
		{"sdk-traces", hooks(tracers, otelsocketio.WithoutMetrics())},
		{"sdk-metrics", hooks(meters, otelsocketio.WithoutTraces())},
	} {
		b.Run(bc.name, func(b *testing.B) { benchmarkEventDispatch(b, bc.hooks) })
	}
	b.Run("noop-calls", func(b *testing.B) {
		call := noopEvent()
		b.ReportAllocs()
		for b.Loop() {
			call()
		}
	})
}

func benchmarkEventDispatch(b *testing.B, hooks func() (*engineio.Hooks, *socketio.Hooks)) {
	engine, socket := hooks()
	srv, err := socketio.NewServer(socketio.Options{
		Logger: slog.New(slog.DiscardHandler),
		Hooks:  socket,
		Engine: engineio.Options{Hooks: engine, PingInterval: time.Hour},
	})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = srv.Close() }()
	n, err := srv.Namespace(context.Background(), "/")
	if err != nil {
		b.Fatal(err)
	}
	if err := socketio.NewAckEvent[string, string]("echo").Handle(n, func(_ context.Context, _ *socketio.Socket, v string) (string, error) {
		return v, nil
	}); err != nil {
		b.Fatal(err)
	}

	conn := &memoryConn{in: make(chan []byte, 1), got: make(chan struct{}, 1), closed: make(chan struct{}), answer: []byte("\"}")}
	r := httptest.NewRequest(http.MethodGet, "/socket.io/?EIO=4&transport=websocket", nil)
	for k, v := range map[string]string{
		"Connection": "Upgrade", "Upgrade": "websocket", "Sec-WebSocket-Version": "13", "Sec-WebSocket-Key": "dGhlIHNhbXBsZSBub25jZQ==",
	} {
		r.Header.Set(k, v)
	}
	go srv.ServeHTTP(hijackable{httptest.NewRecorder(), conn}, r)
	frame := func(message string) []byte { // a final text frame of less than 126 bytes, with a mask of zeros
		return append([]byte{0x81, 0x80 | byte(len(message)), 0, 0, 0, 0}, message...)
	}
	conn.in <- frame("40")
	<-conn.got // the answer to the CONNECT ends with the sid

	text := strings.Repeat("m", 64)
	conn.answer = []byte(`431[null,"` + text + `"]`)
	message := frame(`421["echo","` + text + `"]`)
	b.ReportAllocs()
	for b.Loop() {
		conn.in <- message
		<-conn.got
	}
}
