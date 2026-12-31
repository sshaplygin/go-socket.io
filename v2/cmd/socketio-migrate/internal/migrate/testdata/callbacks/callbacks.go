// Package callbacks has the callbacks of a namespace.
package callbacks

import (
	"context"
	"errors"
	"log"

	socketio "github.com/sshaplygin/go-socket.io" // want `#imports`
)

func literals(server *socketio.Server) error {
	server.OnConnect("/", func(s socketio.Conn) error { // want `OnConnect gets a context, .* .A, .*#callbacks` `the namespace becomes the variable nsp with .* .A, .*#namespaces` `#conn`
		if s.ID() == "" { // want `#rooms`
			return errors.New("no ID")
		}
		return nil
	})
	server.OnDisconnect("/", func(s socketio.Conn, reason string) { log.Print(s.Namespace(), reason) }) // want `OnDisconnect gets .*A, ` `#conn` `Namespace becomes the name .* .A, .*#namespaces`
	server.OnError("/", func(_ socketio.Conn, err error) { log.Print(err) })                            // want `OnError gets .*A, ` `#conn`
	return nil
}

func panics(server *socketio.Server) {
	server.OnConnect("/chat", func(socketio.Conn) error { return nil }) // want `OnConnect gets .*; v1 could not fail here: return the error instead of the panic .B, .*#callbacks` `#namespaces` `#conn`
}

type app struct {
	server *socketio.Server
	log    *log.Logger
}

func (a *app) connect(s socketio.Conn) error { // want `#conn`
	s.Emit("name", s.Namespace()) // want `B, .*#events` `the tool does not rewrite socketio.Conn.Namespace .C, .*#mapping`
	return nil
}

func disconnect(s socketio.Conn, reason string) {} // want `#conn`

func reporter(l *log.Logger) func(socketio.Conn, error) { // want `#conn`
	return func(_ socketio.Conn, err error) { l.Print(err) } // want `#conn`
}

// functions registers functions that keep their signature. The call of reporter happens once.
func (a *app) functions(ctx context.Context) error {
	chat := a.server.Of("/chat")    // want `Of becomes Server.Namespace`
	chat.OnConnect(a.connect)       // want `#callbacks`
	chat.OnDisconnect(disconnect)   // want `#callbacks`
	chat.OnError(reporter(a.log))   // want `#callbacks`
	a.server.Of("/").OnError(nil)   // want `the tool does not rewrite socketio.ServerNamespace.OnError, .*C, ` `#namespaces`
	defer chat.OnConnect(a.connect) // want `B, .*#callbacks`
	return nil
}

// names has a variable ctx of the application in the callback, which keeps its meaning.
func names(ctx context.Context, server *socketio.Server) error {
	server.OnConnect("/", func(s socketio.Conn) error { // want `#callbacks` `#namespaces` `#conn`
		s.Join("a") // want `#rooms`
		return context.Cause(ctx)
	})
	server.OnError("/", func(s socketio.Conn, err error) { // want `#callbacks` `#conn`
		ctx := context.Background()
		log.Print(ctx, server.RoomLen("/", "a")) // want `#rooms`
	})
	return nil
}
