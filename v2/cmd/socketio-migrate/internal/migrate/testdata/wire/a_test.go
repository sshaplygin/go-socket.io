package wire

import (
	"testing"

	"github.com/sshaplygin/go-socket.io/engineio/transport/polling" // want `#imports`
)

func TestName(t *testing.T) {
	const path = "/socket.io/?EIO=3&transport=" // want `a client of Engine.IO 4 has EIO=4 \[C\W .*#wire-upgrade`
	if path+name(polling.Default) == "" {
		t.Error("no path")
	}
}
