// Package wire has what the other protocol of v2 needs. The build with v2 does not fail there: the
// comments write the category C in a form that the check of the build does not know.
package wire

import (
	"github.com/sshaplygin/go-socket.io/engineio/transport" // want `move the JavaScript clients to socket.io-client 4.x \[C\W .*#javascript-client` `#imports`
	"github.com/sshaplygin/go-socket.io/logger"             // want `#imports`
)

var log = logger.Log

func name(t transport.Transport) string { return t.Name() }
