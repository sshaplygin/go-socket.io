package client_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/client"
)

// The descriptors are the same on both sides.
var (
	chat = socketio.NewEvent[string]("chat")
	join = socketio.NewAckEvent[string, int]("join")
)

// server is the other side of the example. An application has a socketio.Server in another
// program, or a Node server.
func server() (*socketio.Server, error) {
	srv, err := socketio.NewServer(socketio.Options{})
	if err != nil {
		return nil, err
	}
	rooms, err := srv.Namespace(context.Background(), "/rooms")
	if err != nil {
		return nil, err
	}
	return srv, errors.Join(
		rooms.Use(func(_ context.Context, _ *socketio.Socket, auth json.RawMessage) error {
			if string(auth) != `{"token":"t"}` {
				return errors.New("not authorized")
			}
			return nil
		}),
		join.Handle(rooms, func(ctx context.Context, s *socketio.Socket, name string) (int, error) {
			if err := s.Join("lobby"); err != nil {
				return 0, err
			}
			if err := chat.Emit(ctx, s, "welcome, "+name); err != nil {
				return 0, err
			}
			return rooms.RoomLen(ctx, "lobby")
		}),
	)
}

func Example() {
	srv, err := server()
	if err != nil {
		panic(err)
	}
	defer func() { _ = srv.Close() }()
	listener := httptest.NewServer(srv)
	defer listener.Close()

	cl, err := client.New(listener.URL+"/rooms", client.WithAuth(json.RawMessage(`{"token":"t"}`)))
	if err != nil {
		panic(err)
	}
	defer func() { _ = cl.Close() }()

	// A handler that is registered before Connect gets every event.
	received := make(chan string)
	err = chat.HandleClient(cl, func(ctx context.Context, _ socketio.Endpoint, text string) error {
		select {
		case received <- text:
			return nil
		case <-ctx.Done(): // the connection has ended
			return ctx.Err()
		}
	})
	if err != nil {
		panic(err)
	}

	// Connect returns once the server has accepted the client.
	ctx := context.Background()
	if err := cl.Connect(ctx); err != nil {
		var rejected *socketio.ConnectError
		if errors.As(err, &rejected) {
			fmt.Println("rejected:", rejected.Message)
		}
		panic(err)
	}
	members, err := join.EmitWithAck(ctx, cl, "gopher")
	if err != nil {
		panic(err)
	}
	fmt.Println("members:", members)
	fmt.Println(<-received)
	// Output:
	// members: 1
	// welcome, gopher
}
