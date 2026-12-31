// Package namespaces has the uses of Server.Of.
package namespaces

import (
	"context"
	"net/http"

	socketio "github.com/sshaplygin/go-socket.io" // want `#imports`
)

func define(server *socketio.Server) error {
	chat := server.Of("/chat") // want `Of becomes Server.Namespace, which takes a context and returns an error .A, .*#namespaces`
	_ = chat.To("a")           // want `#rooms`
	_ = server.Of("/chat")     // want `Of becomes the variable chat`
	return nil
}

// handlers has uses in function literals only.
func handlers(server *socketio.Server, mux *http.ServeMux) error {
	mux.HandleFunc("/a", func(w http.ResponseWriter, r *http.Request) {
		_ = server.Of("/").To("a") // want `Of becomes the variable nsp with the result of Server.Namespace` `#rooms`
	})
	mux.HandleFunc("/b", func(w http.ResponseWriter, r *http.Request) {
		_ = server.Of("").To("b") // want `Of becomes the variable nsp` `#rooms`
	})
	return nil
}

func several(ctx context.Context, server *socketio.Server, admin bool) error {
	nsp := "taken"
	_ = nsp
	_ = server.Of("/").To("a") // want `variable nsp2 ` `#rooms`
	if admin {
		// Only a server with an admin has this namespace.
		_ = server.Of("/admin/logs").To("a") // want `variable nspAdminLogs ` `#rooms`
		_ = server.Of("/admin/logs").Name()  // want `variable nspAdminLogs`
	}
	return nil
}

func byName(server *socketio.Server, names []string, name string) error {
	_ = server.Of(name).To("a") // want `variable nsp ` `#rooms`
	for _, name := range names {
		nsp := server.Of(name) // want `Of becomes Server.Namespace`
		_ = nsp.To("a")        // want `#rooms`
	}
	return nil
}

func statement(server *socketio.Server) error {
	server.Of("/one")            // want `Of becomes Server.Namespace`
	server.Of("/two")            // want `Of becomes the variable`
	_ = server.Of("/two").Name() // want `Of becomes the variable`
	return nil
}

func cases(server *socketio.Server, kind int) error {
	switch kind {
	case 1:
		_ = server.Of("/").Name() // want `Of becomes the variable`
	case 2:
		_ = server.Of("/").Name() // want `Of becomes the variable`
	}
	return nil
}

type app struct {
	server *socketio.Server
	chat   *socketio.ServerNamespace // want `#namespaces`
}

var global *socketio.Server

// later must not read the server before the handler runs.
func (a *app) later(mux *http.ServeMux) {
	mux.HandleFunc("/a", func(w http.ResponseWriter, r *http.Request) {
		_ = a.server.Of("/").To("a") // want `B, .*#namespaces` `#rooms`
	})
	mux.HandleFunc("/b", func(w http.ResponseWriter, r *http.Request) {
		_ = global.Of("/").To("a") // want `B, .*#namespaces` `#rooms`
	})
}

func (a *app) start() error {
	a.server = socketio.NewServer() // want `#options` `#cors`
	a.chat = a.server.Of("/chat")   // want `Of becomes Server.Namespace`
	http.HandleFunc("/a", func(w http.ResponseWriter, r *http.Request) {
		_ = a.server.Of("/").Name() // want `Of becomes the variable`
	})
	return nil
}

func replaced(server, other *socketio.Server) error {
	_ = server.Of("/").Name() // want `Of becomes Server.Namespace`
	server = other
	_ = server.Of("/").Name() // want `Of becomes the variable`
	return nil
}
