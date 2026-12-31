// Package adapter has connections that become values of an interface of the project.
package adapter

import (
	"net/http"

	socketio "github.com/sshaplygin/go-socket.io" // want `#imports`

	"example.com/app/adapter/hub"
)

type socketioMigrateWireAdapter struct{}

type peer interface {
	ID() string
	Namespace() string
	Context() interface{}
	SetContext(interface{})
	Rooms() []string
	LeaveAll()
	Disconnect()
	RemoteHeader() http.Header
}

func serve(server *socketio.Server, h *hub.Hub, peers chan<- peer) error {
	server.OnConnect("/lab", func(s socketio.Conn) error { // want `#callbacks` `#namespaces` `#conn`
		h.Add(s)   // want `does not implement hub.Wire: the adapter socketioMigrateWireAdapter2 does. An event that cannot be encoded .* .B, .*#adapter`
		peers <- s // want `the adapter socketioMigratePeerAdapter does.*B, `
		return nil
	})
	return nil
}

func add(s socketio.Conn, h *hub.Hub) { // want `#conn`
	h.Add(s) // want `Write the namespace of the socket .B, `
}
