// Package unsupported has the parts of v1 that the tool leaves to the application.
package unsupported

import (
	"context"
	"fmt"

	socketio "github.com/sshaplygin/go-socket.io"                   // want `#imports`
	"github.com/sshaplygin/go-socket.io/adapter/redis"              // want `does not rewrite package adapter/redis of v1 .C, .*#imports`
	"github.com/sshaplygin/go-socket.io/client"                     // want `C, .*#imports`
	"github.com/sshaplygin/go-socket.io/engineio"                   // want `#imports`
	"github.com/sshaplygin/go-socket.io/engineio/transport/polling" // want `#imports`
	"github.com/sshaplygin/go-socket.io/parser"                     // want `C, .*#imports`
)

type user struct{ name string }

func register(server *socketio.Server) {
	server.OnConnect("/", func(s socketio.Conn) error { // want `the tool does not rewrite socketio.Server.OnConnect .C, .*#mapping` `#conn`
		s.SetContext(&user{}) // want `does not rewrite socketio.Conn.SetContext.*C, `
		s.Join("chat")        // want `#rooms`
		return nil
	})
	server.OnEvent("/", "message", func(s socketio.Conn, text string) string { // want `OnEvent.*C, ` `#conn`
		u, _ := s.Context().(*user)                                        // want `socketio.Conn.Context, and v2 uses the name in another way .C, `
		s.Emit("message", s.ID(), text)                                    // want `socketio.Conn.Emit .C, ` `#rooms`
		_ = s.To("chat").Emit("message", u.name)                           // want `socketio.Conn.To, .*C, ` `socketio.Emitter.Emit .C, `
		s.Emit("file", parser.Buffer{Data: []byte("a")})                   // want `socketio.Conn.Emit .C, `
		fmt.Println(server.RoomLen("/", "chat"), s.Rooms(), s.Namespace()) // want `RoomLen.*C, ` `Rooms.*C, ` `Namespace.*C, `
		s.LeaveAll()                                                       // want `LeaveAll.*C, `
		return text
	})
	server.OnDisconnect("/", func(s socketio.Conn, reason string) {}) // want `OnDisconnect.*C, ` `#conn`
	server.OnError("/", func(s socketio.Conn, err error) {})          // want `OnError.*C, ` `#conn`
}

func typed(ctx context.Context, server *socketio.Server) error {
	event := socketio.NewEvent[string]("message")                                            // want `socketio.NewEvent, and v2 uses.*C, `
	nsp := server.Of("/")                                                                    // want `#namespaces`
	nsp.OnConnect(func(socketio.Conn) error { return nil })                                  // want `socketio.ServerNamespace.OnConnect, .*C, ` `#conn`
	return event.Handle(nsp, func(ctx context.Context, s socketio.Conn, text string) error { // want `socketio.Event.Handle.*C, ` `#conn`
		return event.Emit(ctx, s, text) // want `socketio.Event.Emit.*C, `
	})
}

func run(server *socketio.Server) error {
	fmt.Println(server.Count())                                 // want `socketio.Server.Count, .*C, `
	defer server.Close()                                        // want `socketio.Server.Close, .*C, `
	fmt.Println((&polling.Transport{Compression: true}).Name()) // want `polling.Transport.Compression .C, `
	return server.Serve()                                       // want `socketio.Server.Serve .C, `
}

func dial() (*client.Client, error) { return client.New("http://localhost") }

var redisFactory = redis.New

type session struct {
	engineio.Conn // want `engineio.Conn, .*C, `
}

func (s session) end() error { return s.Conn.Close() } // want `the field has the name of the embedded type engineio.Conn.*C, ` `engineio.Conn.Close, .*C, `
