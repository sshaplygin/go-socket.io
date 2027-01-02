// Package server is the server side of the namespace /chat of package event, with the options and the
// telemetry of its Socket.IO server.
package server

import (
	"log/slog"

	socketio "github.com/sshaplygin/go-socket.io/v2"
	"github.com/sshaplygin/go-socket.io/v2/engineio"
)

// Options returns the options of the Socket.IO server. Everything that a deployment of the chat selects
// belongs here, the adapter included: without one the server reaches its own sockets only.
func Options(log *slog.Logger, t *Telemetry) socketio.Options {
	engineHooks, socketHooks := t.hooks()
	return socketio.Options{
		Logger: log, // also of Engine.IO
		Hooks:  socketHooks,
		Engine: engineio.Options{Hooks: engineHooks},
	}
}
