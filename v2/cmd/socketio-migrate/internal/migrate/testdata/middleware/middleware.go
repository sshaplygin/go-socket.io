// Package middleware has the middleware of a namespace.
package middleware

import (
	"errors"

	socketio "github.com/sshaplygin/go-socket.io" // want `#imports`
)

func register(server *socketio.Server) error {
	server.Use("/", func(s socketio.Conn) error { // want `the middleware gets a context and the credentials of the client, .* .B, .*#callbacks` `#namespaces` `#conn`
		if s.Handshake().Query.Get("token") == "" {
			return errors.New("unauthorized")
		}
		s.SetContext("user") // want `#data`
		s.Join("users")      // want `#rooms`
		s.Emit("welcome", 1) // want `#events`
		return nil
	})
	nsp := server.Of("/admin")                        // want `#namespaces`
	nsp.Use(func(socketio.Conn) error { return nil }) // want `B, .*#callbacks` `#conn`
	nsp.Use(check)                                    // want `B, .*#callbacks`
	server.Of("/").Use(limit(3))                      // want `B, .*#callbacks` `#namespaces`
	return nil
}

func check(s socketio.Conn) error { return nil } // want `#conn`

func limit(n int) func(socketio.Conn) error { return check } // want `#conn`

func kept(nsp *socketio.ServerNamespace) { // want `#namespaces`
	nsp.Use(nil) // want `socketio.ServerNamespace.Use, and v2 uses the name in another way: .* .C, .*#callbacks`
}
