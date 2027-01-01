package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/client"
	"github.com/sshaplygin/go-socket.io/v2/parser"
)

// lateAdapter begins a broadcast of a socket to the others only when that socket has ended.
type lateAdapter struct {
	socketio.Adapter
	sockets socketio.LocalSockets
	leave   func() // ends the client of the socket
}

func (a lateAdapter) Broadcast(ctx context.Context, p parser.Packet, o socketio.BroadcastOptions) (socketio.BroadcastResult, error) {
	a.leave()
	for {
		if _, connected := a.sockets.Snapshot(socketio.SocketID(o.Except[0])); !connected {
			return a.Adapter.Broadcast(ctx, p, o)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestSenderLeaves: the others get the message of a client that leaves while it is sent to them.
func TestSenderLeaves(t *testing.T) {
	// The deadline is only how long a failed test waits.
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	var sender *client.Client
	srv, err := socketio.NewServer(socketio.Options{Adapter: func(ctx context.Context, n *socketio.Namespace) (socketio.Adapter, error) {
		memory, err := socketio.MemoryAdapter(ctx, n)
		return lateAdapter{memory, n.LocalSockets(), func() { _ = sender.Close() }}, err
	}})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()
	defer func() { _ = srv.Close() }()
	if err := registerChat(ctx, srv); err != nil {
		t.Fatal(err)
	}

	receiver, err := client.New(ts.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = receiver.Close() }()
	got := make(chan message, 1)
	if err := userMessage.HandleClient(receiver, func(_ context.Context, _ socketio.Endpoint, m message) error {
		got <- m
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := receiver.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if sender, err = client.New(ts.URL); err != nil {
		t.Fatal(err)
	}
	if err := sender.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if err := newMessage.Emit(ctx, sender, "hello"); err != nil {
		t.Fatal(err)
	}
	select {
	case m := <-got:
		if m.Message != "hello" {
			t.Errorf("got %+v", m)
		}
	case <-ctx.Done():
		t.Error("no message")
	}
}

// TestServeEndpointFails: serve ends the Socket.IO server and returns the error of the endpoint, also when
// another one works.
func TestServeEndpointFails(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = occupied.Close() }()
	closed := &http.Server{Addr: "127.0.0.1:0"}
	if err := closed.Close(); err != nil { // Serve returns http.ErrServerClosed at once
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name     string
		endpoint *http.Server
		failed   func(error) bool
	}{
		{"Serve", closed, func(err error) bool { return errors.Is(err, http.ErrServerClosed) }},
		{"Listen", &http.Server{Addr: occupied.Addr().String()}, func(err error) bool {
			var opErr *net.OpError
			return errors.As(err, &opErr) && opErr.Op == "listen"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The deadline is only how long a failed test waits.
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			srv, err := socketio.NewServer(socketio.Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = srv.Close() }()
			if err := serve(ctx, srv, &http.Server{Addr: "127.0.0.1:0"}, tc.endpoint); !tc.failed(err) {
				t.Errorf("serve: %v", err)
			}
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/socket.io/?EIO=4&transport=polling", nil))
			if w.Code != http.StatusServiceUnavailable {
				t.Errorf("HTTP %d after serve, want 503", w.Code)
			}
		})
	}
}
