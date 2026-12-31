package variant

import (
	"testing"

	socketio "github.com/sshaplygin/go-socket.io" // want `#imports`
)

// nsp has the name of the variable that the tool adds to enter.
var nsp = "/"

func TestEnter(t *testing.T) {
	t.Log(nsp)
	server := socketio.NewServer() // want `#options` `#cors`
	if server == nil {
		t.Fatal("no server")
	}
}
