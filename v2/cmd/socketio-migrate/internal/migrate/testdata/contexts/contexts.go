// Package contexts has the sources of the context of a new parameter.
package contexts

import (
	stdcontext "context"
	"net/http"

	socketio "github.com/sshaplygin/go-socket.io" // want `#imports`
)

func parameter(ctx stdcontext.Context, server *socketio.Server) error {
	_ = server.Of("/").Name() // want `#namespaces`
	return nil
}

func none(server *socketio.Server) error {
	_ = server.Of("/").Name() // want `#namespaces`
	return nil
}

func unnamed(_ stdcontext.Context, server *socketio.Server) error {
	_ = server.Of("/").Name() // want `#namespaces`
	return nil
}

func enclosing(outer stdcontext.Context, server *socketio.Server) func(stdcontext.Context) error {
	return func(inner stdcontext.Context) error {
		chat := server.Of("/" + http.MethodGet) // want `#namespaces`
		_ = chat.Name()
		return nil
	}
}
