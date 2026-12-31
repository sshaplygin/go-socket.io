package current

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/client"

	"github.com/sshaplygin/go-socket.io/v2/_examples/gradual-migration/chat"
)

// otherServer gets each message first. Its Broadcast returns when the socket of the sender has ended.
type otherServer struct {
	sockets socketio.LocalSockets
	leave   func() // ends the client of the sender
}

func (s *otherServer) Count() int { return 0 }

func (s *otherServer) Broadcast(_ context.Context, m chat.Message) {
	s.leave()
	for {
		if _, connected := s.sockets.Snapshot(socketio.SocketID(m.From)); !connected {
			return
		}
		time.Sleep(time.Millisecond)
	}
}

// TestSenderLeaves: the others get the message of a client that leaves while it is sent to them.
func TestSenderLeaves(t *testing.T) {
	// The deadline is only how long a failed test waits.
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	c := &chat.Chat{}
	srv, err := New(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	other := &otherServer{sockets: srv.nsp.LocalSockets()}
	c.Add(other)
	c.Add(srv)
	ts := httptest.NewServer(srv)
	defer ts.Close()
	defer func() { _ = srv.Close() }()

	connect := func(got chan<- chat.Message) *client.Client {
		t.Helper()
		cl, err := client.New(ts.URL)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cl.Close() })
		if err := posted.HandleClient(cl, func(_ context.Context, _ socketio.Endpoint, m chat.Message) error {
			got <- m
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := cl.Connect(ctx); err != nil {
			t.Fatal(err)
		}
		return cl
	}
	got := make(chan chat.Message, 1)
	connect(got)
	sender := connect(make(chan chat.Message, 1))
	other.leave = func() { _ = sender.Close() }
	if err := socketio.NewEvent[string]("message").Emit(ctx, sender, "hello"); err != nil {
		t.Fatal(err)
	}
	select {
	case m := <-got:
		if m.Text != "hello" {
			t.Errorf("got %+v", m)
		}
	case <-ctx.Done():
		t.Error("no message")
	}
}
