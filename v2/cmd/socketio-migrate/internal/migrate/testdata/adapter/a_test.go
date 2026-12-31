package adapter

import (
	"testing"

	socketio "github.com/sshaplygin/go-socket.io" // want `#imports`

	"example.com/app/adapter/hub"
)

// The first conversion in the order of the file names is here, and the adapter is in adapter.go.
func TestAdd(t *testing.T) {
	server := socketio.NewServer() // want `#options` `#cors`
	h := &hub.Hub{}
	server.OnConnect("/", func(s socketio.Conn) error { // want `#callbacks` `#namespaces` `#conn`
		h.Add(s) // want `the adapter socketioMigrateWireAdapter2 does.*B, `
		return nil
	})
	if server == nil {
		t.Fatal("no server")
	}
}
