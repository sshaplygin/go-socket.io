// Command program is a server that the tests of the tool run: after the rewrite its answers on the
// wire have to be those of v1.
package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"

	socketio "github.com/sshaplygin/go-socket.io" // want `#imports`
)

type item struct {
	Name string `json:"name"`
}

type wire interface {
	Emit(event string, args ...interface{})
}

func main() {
	if err := run(context.Background()); err != nil {
		panic(err)
	}
}

func run(ctx context.Context) error {
	server := socketio.NewServer() // want `#options` `#cors`
	defer server.Close()           // want `#close`
	register(server)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	go server.Serve() // want `#serve`
	fmt.Fprintln(os.Stdout, listener.Addr())
	return http.Serve(listener, server)
}

func register(server *socketio.Server) {
	server.OnConnect("/", func(s socketio.Conn) error { // want `#callbacks` `#namespaces` `#conn`
		s.Emit("ask", item{"a"}, func(answer string) { // want `#acks`
			s.Emit("answered", answer) // want `#events`
		})
		return nil
	})
	server.OnEvent("/", "value", func(s socketio.Conn, i item) string { return i.Name })         // want `#events` `#conn`
	server.OnEvent("/", "none", func(s socketio.Conn, i item) {})                                // want `#events` `#conn`
	server.OnEvent("/", "empty", func(s socketio.Conn) string { return s.Namespace() })          // want `#events` `#conn` `#namespaces`
	server.OnEvent("/", "two", func(s socketio.Conn, a, b int) (int, int) { return b, a })       // want `#events` `#conn`
	server.OnEvent("/", "opaque", func(s socketio.Conn, v interface{}) interface{} { return v }) // want `#events` `#conn`
	server.OnEvent("/", "fail", func(s socketio.Conn, fail bool) error {                         // want `#events` `#conn`
		if fail {
			return errors.New("failed")
		}
		return nil
	})
	server.OnEvent("/", "wire", func(s socketio.Conn, name string) { // want `#events` `#conn`
		wire(s).Emit("wired", name, []byte{1}, item{name}) // want `#adapter`
	})
	server.OnEvent("/", "join", func(s socketio.Conn, room string) int { // want `#events` `#conn`
		s.SetContext(room)                                  // want `#data`
		s.Join(room)                                        // want `#rooms`
		s.To(room).Emit("joined", room, len(s.Rooms()))     // want `#rooms` `#events` `#rooms`
		server.BroadcastToRoom("/", room, "all", "welcome") // want `#events`
		s.Volatile().Emit("volatile", 1)                    // want `#events`
		return server.RoomLen("/", room)                    // want `#rooms`
	})
	server.OnDisconnect("/", func(s socketio.Conn, reason string) { // want `#callbacks` `#conn`
		if room, ok := s.Context().(string); ok { // want `#data`
			server.BroadcastToRoom("/", room, "left", reason) // want `#events`
		}
	})
	server.OnConnect("/closed", func(s socketio.Conn) error { return errors.New("not today") }) // want `#callbacks` `#namespaces` `#conn`
}
