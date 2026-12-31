package main

import (
	"context"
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
