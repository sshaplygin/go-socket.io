// Package imports has the forms of an import declaration.
package imports

import (
	"log/slog"

	"github.com/sshaplygin/go-socket.io"                   // want `the import path becomes github.com/sshaplygin/go-socket.io/v2 \[A, .*#imports`
	"github.com/sshaplygin/go-socket.io/engineio"          // want `the import path becomes github.com/sshaplygin/go-socket.io/v2/engineio `
	_ "github.com/sshaplygin/go-socket.io/engineio/parser" // want `C, .*#imports`
	v1log "github.com/sshaplygin/go-socket.io/logger"      // want `the import path becomes github.com/sshaplygin/go-socket.io/v2/logger `
)

func newServer(log *slog.Logger) (*socketio.Server, error) {
	return socketio.NewServer( // want `A, .*#options` `B, .*#cors`
		socketio.WithLogger(v1log.Wrap(log)),                           // want `WithLogger becomes the field Logger`
		socketio.WithEngineOptions(engineio.WithPingInterval(maximum)), // want `WithEngineOptions becomes the field Engine` `WithPingInterval becomes the field PingInterval`
	), nil
}
