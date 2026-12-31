package variant_test

import (
	"testing"

	socketio "github.com/sshaplygin/go-socket.io" // want `#imports`
)

func TestServer(t *testing.T) {
	http(t, socketio.NewServer()) // want `#options` `#cors`
}

func http(t *testing.T, server *socketio.Server) { t.Log(server) }
