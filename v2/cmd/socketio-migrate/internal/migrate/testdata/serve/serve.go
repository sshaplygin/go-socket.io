// Package serve has the start and the end of a server.
package serve

import (
	"context"
	"log"

	socketio "github.com/sshaplygin/go-socket.io" // want `#imports`
)

func statements(server *socketio.Server) {
	go server.Serve() // want `v2 has no Serve: the server runs from NewServer on .A, .*#serve`
	server.Serve()    // want `A, .*#serve`

	// The server runs beside the application.
	go func() {
		_ = server.Serve() // want `A, .*#serve`
	}()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = server.Serve() // want `A, .*#serve`
	}()
	<-done
}

func start(ctx context.Context) error {
	server := socketio.NewServer() // want `#options` `#cors`
	go server.Serve()              // want `A, .*#serve`
	return nil
}

func result(ctx context.Context, server *socketio.Server) error {
	go func() {
		if err := server.Serve(); err != nil { // want `the result arrives when the context ends, not when the server is closed .B, `
			log.Print(err)
		}
	}()
	return server.Serve() // want `B, .*#serve`
}

func noContext(server *socketio.Server) error {
	return server.Serve() // want `Remove the wait for it .B, `
}

func end(server *socketio.Server) (err error) {
	defer server.Close()                   // want `Close becomes Shutdown, .* .B, .*#close`
	server.Close()                         // want `#close`
	if err := server.Close(); err != nil { // want `#close`
		return err
	}
	return server.Close() // want `#close`
}

// kept has the method as a value.
func kept(server *socketio.Server) func() error {
	return server.Close // want `socketio.Server.Close, and v2 uses the name in another way .C, `
}
