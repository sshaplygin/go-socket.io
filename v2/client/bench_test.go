package client

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/polling"
	"github.com/sshaplygin/go-socket.io/v2/engineio/transport/websocket"
	"github.com/sshaplygin/go-socket.io/v2/internal/sio"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

var (
	quiet     = slog.New(slog.DiscardHandler)
	echo      = socketio.NewAckEvent[string, string]("echo")
	plainText = socketio.NewEvent[string]("text")
)

// benchServer returns a server that answers "echo" and takes "text".
func benchServer(b *testing.B) *socketio.Server {
	b.Helper()
	srv, err := socketio.NewServer(socketio.Options{Logger: quiet})
	require.NoError(b, err)
	n, err := srv.Namespace(bg, "/")
	require.NoError(b, err)
	require.NoError(b, echo.Handle(n, func(_ context.Context, _ *socketio.Socket, v string) (string, error) { return v, nil }))
	require.NoError(b, plainText.Handle(n, func(context.Context, *socketio.Socket, string) error { return nil }))
	b.Cleanup(func() { require.NoError(b, srv.Close()) })
	return srv
}

// BenchmarkEmitWithAck is one request of the client and the answer of the server over a websocket
// connection on the loopback interface, the server included.
func BenchmarkEmitWithAck(b *testing.B) {
	ts := httptest.NewServer(benchServer(b))
	defer ts.Close()
	cl, err := New(ts.URL, WithTransports(websocket.Default), WithLogger(quiet))
	require.NoError(b, err)
	defer func() { require.NoError(b, cl.Close()) }()
	require.NoError(b, cl.Connect(bg))
	b.ReportAllocs()
	for b.Loop() {
		if _, err := echo.EmitWithAck(bg, cl, "hello"); err != nil {
			b.Fatal(err)
		}
	}
}

// memoryListener is a listener without a network, whose connections use no port: thousands of clients
// in a second would take all of them.
type memoryListener struct {
	conns chan net.Conn
	done  chan struct{}
	close func()
}

func (l *memoryListener) Accept() (net.Conn, error) {
	select {
	case conn := <-l.conns:
		return conn, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *memoryListener) Close() error   { l.close(); return nil }
func (l *memoryListener) Addr() net.Addr { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 80} }

func (l *memoryListener) dial(string, string) (net.Conn, error) {
	ours, theirs := net.Pipe()
	select {
	case l.conns <- theirs:
		return ours, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

// BenchmarkConnect is the life of a client that has something to say: New, the emits before Connect,
// Connect, a request behind them, whose answer shows that the server has handled them, and Close,
// which does not wait for the end of the connection. The connections are in memory, and the server is
// included. Over polling the client sends each event in a POST of its own, so a network adds a round
// trip for each of them.
func BenchmarkConnect(b *testing.B) {
	l := &memoryListener{conns: make(chan net.Conn), done: make(chan struct{})}
	l.close = sync.OnceFunc(func() { close(l.done) })
	roundTripper := &http.Transport{DialContext: func(_ context.Context, network, addr string) (net.Conn, error) { return l.dial(network, addr) }}
	server := &http.Server{Handler: benchServer(b)}
	served := make(chan struct{})
	go func() {
		defer close(served)
		_ = server.Serve(l) // until Close
	}()
	b.Cleanup(func() {
		_ = server.Close()
		<-served
		roundTripper.CloseIdleConnections()
	})
	for _, tr := range []transport.Transport{
		&websocket.Transport{NetDial: l.dial}, &polling.Transport{Client: &http.Client{Transport: roundTripper}},
	} {
		for _, held := range []int{0, 500} {
			b.Run(fmt.Sprintf("%s/held=%d", tr.Name(), held), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					cl, err := New("http://127.0.0.1", WithTransports(tr), WithLogger(quiet))
					if err != nil {
						b.Fatal(err)
					}
					for range held {
						if err := plainText.Emit(bg, cl, "hello"); err != nil {
							b.Fatal(err)
						}
					}
					if err := cl.Connect(bg); err != nil {
						b.Fatal(err)
					}
					if _, err := echo.EmitWithAck(bg, cl, "hello"); err != nil {
						b.Fatal(err)
					}
					_ = cl.Close()
				}
			})
		}
	}
}

// quietConn is a connection that nobody reads or writes.
type quietConn struct{ engineConn }

func (quietConn) ID() string { return "id" }

// BenchmarkClientEventDispatch handles one event of 64 characters that asks for an acknowledgement: it
// decodes the message, queues the event, calls the typed handler and queues the encoded answer. It
// is BenchmarkEventDispatch of package socketio for the client: all of it runs on one
// goroutine, without a transport and without the start of the goroutine of the handlers.
func BenchmarkClientEventDispatch(b *testing.B) {
	text := strings.Repeat("m", 64)
	benchDispatch(b, false, `21["echo","`+text+`"]`, `31[null,"`+text+`"]`)
}

// BenchmarkClientOffsetDispatch is BenchmarkClientEventDispatch for an event that asks for no
// acknowledgement, on a connection whose server has connection state recovery. With the offset of a
// stored event its payload is decoded twice.
func BenchmarkClientOffsetDispatch(b *testing.B) {
	text := strings.Repeat("m", 64)
	b.Run("without", func(b *testing.B) { benchDispatch(b, true, `2["echo","`+text+`"]`, "") })
	b.Run("with", func(b *testing.B) { benchDispatch(b, true, `2["echo","`+text+`","QBCL6UV.0"]`, "") })
}

// benchDispatch handles message, whose answer is answer, "" for none.
func benchDispatch(b *testing.B, offsets bool, message, answer string) {
	cl, err := New("http://127.0.0.1", WithLogger(quiet))
	require.NoError(b, err)
	handled := 0
	require.NoError(b, echo.HandleClient(cl, func(_ context.Context, _ socketio.Endpoint, v string) (string, error) {
		handled++
		return v, nil
	}))
	s, ses := cl.base, &session{c: cl, conn: quietConn{}, out: cl.out}
	work := func(f func(), answered bool) (queued string) {
		cl.mu.Lock()
		s.working = true // wake would start a goroutine
		cl.mu.Unlock()
		f()
		s.work(nil)
		if !answered {
			return ""
		}
		groups := ses.out.Take()
		ses.out.Done(groups, true)
		return string(groups[0].Messages()[0].Data)
	}
	require.Equal(b, "0", work(func() {
		cl.mu.Lock()
		defer cl.mu.Unlock()
		cl.ses = ses
		s.greet(ses)
		if offsets {
			s.conn.ctx = sio.WithOffsets(s.conn.ctx)
		}
		s.accepted("id")
	}, true))
	assembler, err := parser.NewAssembler(cl.options.limits)
	require.NoError(b, err)
	data := []byte(message)
	b.ReportAllocs()
	for b.Loop() {
		p, _, err := assembler.Text(data)
		if err != nil {
			b.Fatal(err)
		}
		if queued := work(func() { err = ses.handle(p) }, answer != ""); err != nil || queued != answer {
			b.Fatal(queued, err)
		}
	}
	if handled < b.N {
		b.Fatalf("%d of %d events were handled", handled, b.N)
	}
}
