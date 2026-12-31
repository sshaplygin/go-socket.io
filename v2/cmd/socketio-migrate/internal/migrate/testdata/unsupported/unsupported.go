// Package unsupported has the parts of v1 that the tool leaves to the application.
package unsupported

import (
	"context"
	"fmt"
	"net/url"

	socketio "github.com/sshaplygin/go-socket.io"                   // want `#imports`
	"github.com/sshaplygin/go-socket.io/adapter/redis"              // want `does not rewrite package adapter/redis of v1 .C, .*#imports`
	"github.com/sshaplygin/go-socket.io/client"                     // want `C, .*#imports`
	"github.com/sshaplygin/go-socket.io/engineio"                   // want `#imports`
	"github.com/sshaplygin/go-socket.io/engineio/transport/polling" // want `#imports`
	"github.com/sshaplygin/go-socket.io/parser"                     // want `C, .*#imports`
)

func register(server *socketio.Server) error {
	nsp := server.Of("/")                 // want `#namespaces`
	nsp.Use(func(s socketio.Conn) error { // want `the tool does not rewrite socketio.ServerNamespace.Use, and v2 uses the name in another way .C, .*#mapping` `#conn`
		s.Use(func(string, []interface{}) error { return nil }) // want `does not rewrite socketio.Conn.Use .C, `
		return nil
	})
	off := nsp.On("message", func(s socketio.Conn, text string) {}) // want `ServerNamespace.On .C, ` `#conn`
	defer off()
	server.OfFunc(func(name string, _ url.Values) bool { return name == "/room" }) // want `OfFunc .C, `
	return nil
}

func rooms(server *socketio.Server, s socketio.Conn) { // want `#conn`
	fmt.Println(server.JoinRoom("/", "chat", s), server.ClearRoom("/", "chat")) // want `JoinRoom .C, ` `ClearRoom .C, `
	fmt.Println(s.Request().Host, s.EngineConn())                               // want `Request .C, ` `EngineConn .C, `
	s.Emit("file", parser.Buffer{Data: []byte("a")})                            // want `socketio.Conn.Emit .C, `
}

func typed(ctx context.Context, server *socketio.Server) error {
	event := socketio.NewEvent[string]("message")                                            // want `socketio.NewEvent, and v2 uses.*C, `
	nsp := server.Of("/")                                                                    // want `#namespaces`
	return event.Handle(nsp, func(ctx context.Context, s socketio.Conn, text string) error { // want `socketio.Event.Handle.*C, ` `#conn`
		return event.Emit(ctx, s, text) // want `socketio.Event.Emit.*C, `
	})
}

func options() {
	fmt.Println((&polling.Transport{Compression: true}).Name()) // want `polling.Transport.Compression .C, `
}

func dial() (*client.Client, error) { return client.New("http://localhost") }

var redisFactory = redis.New

type session struct {
	engineio.Conn // want `engineio.Conn, .*C, `
}

func (s session) end() error { return s.Conn.Close() } // want `the field has the name of the embedded type engineio.Conn.*C, ` `engineio.Conn.Close, .*C, `
