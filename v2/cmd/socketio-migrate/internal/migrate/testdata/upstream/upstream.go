// Package upstream uses the archived module.
package upstream

import (
	upstream "github.com/googollee/go-socket.io" // want `C, .*#upstream`

	socketio "github.com/sshaplygin/go-socket.io" // follows: the package keeps v1
)

func servers() (*upstream.Server, *socketio.Server) {
	return upstream.NewServer(), socketio.NewServer()
}
